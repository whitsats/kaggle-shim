#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""shim.py —— Kaggle Model Proxy 的本地垫片（OpenAI 兼容）。

# 为什么需要它

Kaggle 的 Model Proxy token **只有 2 小时寿命**（`POST /api/v1/models/proxy/token`
返回 `expiryTime`，约 2h 后失效）。把这种 token 写死进网关配置，两小时后所有请求
就全 401。所以中间加一层：

    OpenAI-compatible clients / DSH  →  127.0.0.1:<port>/v1  →  https://mp-staging.kaggle.net/models/openapi

垫片职责：
  1. 用 Kaggle API Token（KGAT_…）**按需换** proxy token，缓存到快过期（默认剩 5 分钟）
  2. 上游 401 时**自动重换一次**并重试
  3. 把 `/v1/models` 与 `/v1/chat/completions`（含 SSE 流式）原样代理

# Kaggle 侧的真实接口（来自 kagglesdk 0.1.38 与 kaggle-benchmarks 源码）

    POST {www.kaggle.com}/api/v1/models/proxy/token   Bearer KGAT_…  → {token, base_uri, expiry_time}
    GET  {www.kaggle.com}/api/v1/models/proxy/quota   → 每日/每月额度（美元）
    推理  {base_uri}/openapi/chat/completions        Bearer <proxy token>    ← OpenAI 协议
          {base_uri}/genai/...                       ← Google GenAI 协议（本垫片不用）

# 已知的模型行为（实测）

  · 思考内容以 ` thinking…</think>` **包在 content 里**返回（chat completions 规范没有
    独立的 reasoning 字段），下游要自己剥
  · 部分模型不支持 `temperature` / `seed`；qwen/deepseek/gemma/meta 不支持
    structured outputs（见 kaggle-benchmarks 的 proxy_openai.py）
"""

import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH = os.path.join(HERE, "config.json")
LOG_PATH = os.path.join(HERE, "shim.log")

KAGGLE = "https://www.kaggle.com"
UA = "kaggle-api/2.2.5"

with open(CFG_PATH, encoding="utf-8") as f:
    CFG = json.load(f)

PORT = int(CFG.get("port", 7871))
KGAT = CFG["kgat"]
MODELS = CFG.get("models") or []
MARGIN = int(CFG.get("refresh_margin_sec", 300))

_state = {"token": None, "base": None, "exp": 0.0}
_lock = threading.Lock()


def log(msg):
    line = "%s  %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), msg)
    try:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass
    print(line, flush=True)


def parse_iso(ts):
    """解析 '2026-11-10T12:12:57.3869352Z' 这类时间戳（Unix 秒）。

    ⚠ Python 3.10 的 fromisoformat **不认结尾的 Z**，而且小数位有 7 位
    （超过 6 位会报错），所以这里手工规整：截到 6 位小数 + Z→+00:00。
    """
    if not ts:
        return 0.0
    s = str(ts).strip()
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})?$", s)
    if not m:
        return 0.0
    y, mo, d, h, mi, sec, frac, tz = m.groups()
    frac = (frac or "")[:6].ljust(6, "0")
    base = "%s-%s-%sT%s:%s:%s.%s+00:00" % (y, mo, d, h, mi, sec, frac)
    try:
        import datetime

        return datetime.datetime.fromisoformat(base).timestamp()
    except Exception:
        return 0.0


def mint(force=False):
    """取（或续）proxy token。返回 (token, base_uri)。"""
    with _lock:
        now = time.time()
        if not force and _state["token"] and _state["exp"] - now > MARGIN:
            return _state["token"], _state["base"]
        why = "强制" if force else ("首次" if not _state["token"] else "即将过期")
        log("换取 proxy token（%s）…" % why)
        req = urllib.request.Request(
            KAGGLE + "/api/v1/models/proxy/token",
            data=b"{}",
            method="POST",
            headers={
                "Authorization": "Bearer " + KGAT,
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": UA,
                # 让 Kaggle 侧能区分来源（照官方 CLI 的做法）
                "X-Kaggle-CLI-Source": "benchmarks-auth",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                d = json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:300]
            hint = {
                403: "账号缺手机/身份验证（去 kaggle.com/settings 验证）",
                404: "Kaggle Benchmarks 内测没开通（需申请）",
                401: "Kaggle API Token 失效（去 kaggle.com/settings/api 重建）",
            }.get(e.code, "")
            log("换取 token 失败 HTTP %s %s  %s" % (e.code, hint, body))
            raise
        tok = d.get("token") or ""
        base = (d.get("baseUri") or "").rstrip("/")
        exp = parse_iso(d.get("expiryTime"))
        if not tok or not base:
            raise RuntimeError("换取 token 的响应缺字段: %s" % json.dumps(d, ensure_ascii=False)[:200])
        _state.update(token=tok, base=base, exp=exp)
        left = (exp - now) / 60 if exp else -1
        log("新 token 已就绪：base=%s  剩余 %.1f 分钟" % (base, left))
        return tok, base


def upstream_chat(body_bytes, stream):
    """转发一次 chat/completions，带两层重试。

    ① token 失效（401）→ 重换 token 再试一次
    ② 链路瞬态故障（TLS EOF / 连接重置 / DNS 抖动）→ 退避重试

    ⚠ ② 是实测逼出来的：本机走 Clash TUN，TLS 被 MITM，`SSL: UNEXPECTED_EOF_WHILE_READING`
    会随机出现（2026-11-10 一次测试就撞上，网关侧表现为 502）。这类错误发生在
    **响应头到达之前**，此时重试是安全的（请求幂等）。
    """
    retries = int(CFG.get("transient_retries", 3))
    tok, base = mint()
    for attempt in range(1, retries + 1):
        req = urllib.request.Request(
            base + "/openapi/chat/completions",
            data=body_bytes,
            method="POST",
            headers={
                "Authorization": "Bearer " + tok,
                "Content-Type": "application/json",
                "Accept": "text/event-stream" if stream else "application/json",
            },
        )
        try:
            return urllib.request.urlopen(req, timeout=int(CFG.get("upstream_timeout_sec", 300)))
        except urllib.error.HTTPError as e:
            if e.code == 401 and attempt < retries:
                log("上游 401，重换 token 后重试（第 %d 次）" % attempt)
                tok, base = mint(force=True)
                continue
            raise
        except Exception as e:
            # 只重试"还没拿到响应头"的瞬态错误
            if attempt < retries:
                log("上游链路瞬态故障（第 %d/%d 次），退避重试：%s"
                    % (attempt, retries, str(e)[:120]))
                time.sleep(min(0.6 * attempt, 2.0))
                continue
            raise
    raise RuntimeError("unreachable")


def normalize_sse_event(event):
    """规范化一个 SSE 事件：剥掉中间帧的 usage，只让最后一帧携带。

    event 是原始字节（不含结尾的空行）。返回要发给客户端的字节（不含结尾空行）。
    """
    text = event.decode("utf-8", "replace")
    lines = text.split("\n")
    data_lines = [l[5:].strip() for l in lines if l.startswith("data:")]
    if len(data_lines) != 1:
        return event                      # 非单 data 事件（注释/心跳/[DONE]）→ 原样
    payload = data_lines[0]
    if payload == "[DONE]" or not payload:
        return event
    try:
        obj = json.loads(payload)
    except Exception:
        return event                      # 解析不了就原样，别弄坏上游格式
    if not isinstance(obj, dict) or "usage" not in obj:
        return event
    choices = obj.get("choices") or []
    finished = any((c or {}).get("finish_reason") for c in choices)
    usage_only = len(choices) == 0   # OpenAI 惯用的"仅 usage"末帧
    if finished or usage_only:
        return event                      # 末帧/纯 usage 帧：保留
    obj.pop("usage", None)                # 中间帧：剥掉
    new_payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    return ("data: " + new_payload).encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # 静音默认访问日志（我们自己写）
        pass

    # ---------- 工具 ----------
    def _json(self, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _read_body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    # ---------- 路由 ----------
    def do_GET(self):
        path = self.path.split("?")[0].rstrip("/")
        if path == "/livez":
            return self._json(200, {"ok": True, "service": "kaggle-shim"})
        if path in ("/healthz", "/health"):
            # Status probes must never wait for token refresh or the network.
            # Token refresh is serialized by mint(); reading this snapshot does
            # not acquire that lock, so monitoring remains responsive.
            token = _state["token"]
            base = _state["base"]
            exp = _state["exp"]
            left = (exp - time.time()) / 60
            if token and base and left > 0:
                return self._json(200, {"ok": True, "base": base, "token_left_min": round(left, 1)})
            return self._json(503, {"ok": False, "error": "token not ready"})
        if path.endswith("/models"):
            data = [{"id": m, "object": "model", "owned_by": "kaggle"} for m in MODELS]
            return self._json(200, {"object": "list", "data": data})
        return self._json(404, {"error": {"message": "not found: %s" % path}})

    def do_POST(self):
        path = self.path.split("?")[0].rstrip("/")
        if not path.endswith("/chat/completions"):
            return self._json(404, {"error": {"message": "not found: %s" % path}})
        body = self._read_body()
        try:
            obj = json.loads(body.decode("utf-8")) if body else {}
        except Exception as e:
            return self._json(400, {"error": {"message": "请求体不是合法 JSON: %s" % e}})
        stream = bool(obj.get("stream"))
        model = obj.get("model", "")
        try:
            resp = upstream_chat(body, stream)
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            log("上游 %s  model=%s  %s" % (e.code, model, raw[:200]))
            # 原样透传上游的错误体（保持状态码），下游才能看见真实原因
            try:
                return self._json(e.code, json.loads(raw))
            except Exception:
                return self._json(e.code, {"error": {"message": raw[:600]}})
        except Exception as e:
            log("转发失败 model=%s  %s" % (model, str(e)[:200]))
            return self._json(502, {"error": {"message": "shim 转发失败: %s" % str(e)[:300]}})

        if not stream:
            data = resp.read()
            self.send_response(resp.status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return

        # 流式：逐事件转发，并**规范化 usage**。
        #
        # # 为什么不能原样透传（2026-11-10 实测）
        #
        # Kaggle 代理把 `usage` 塞进**每一帧**，而且 `completion_tokens` 是**累加值**：
        #     176 → 200 → 224 → 248 → 267 → 267
        # 标准 OpenAI 只在最后一帧给一次 usage（且是最终值）。客户端按帧累加的话，
        # 一次 267 token 的输出会被算成 1382（5 倍）；长会话几百帧能虚高到
        # "106 万 tok/s" 这种荒唐数字（DSH 的会话统计就是这么爆的）。
        #
        # 所以这里剥掉中间帧的 usage，只保留**最后一帧**（带 finish_reason 的那帧，
        # 或纯 usage 帧）。这样任何客户端看到的都是标准语义。
        self.send_response(resp.status)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        buf = b""
        try:
            while True:
                chunk = resp.read(4096)
                if not chunk:
                    break
                buf += chunk
                # SSE 事件以空行分隔；只处理完整事件
                while True:
                    sep = buf.find(b"\n\n")
                    if sep < 0:
                        break
                    event, buf = buf[:sep], buf[sep + 2:]
                    out = normalize_sse_event(event)
                    if out:
                        self.wfile.write(out + b"\n\n")
                        self.wfile.flush()
            if buf.strip():
                out = normalize_sse_event(buf)
                if out:
                    self.wfile.write(out + b"\n\n")
                    self.wfile.flush()
        except Exception as e:
            log("流式中断 model=%s  %s" % (model, str(e)[:120]))
        finally:
            try:
                resp.close()
            except Exception:
                pass


def main():
    log("=" * 60)
    log("Kaggle Model Proxy 垫片启动：端口 %d · 模型 %d 个 · 续期余量 %d 秒"
        % (PORT, len(MODELS), MARGIN))
    # Bind first: even if Kaggle is slow, liveness remains visible immediately.
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    stop_refresh = threading.Event()

    def refresh_loop():
        while not stop_refresh.is_set():
            try:
                mint()
                until_refresh = _state["exp"] - time.time() - MARGIN
                delay = max(5.0, min(60.0, until_refresh))
            except Exception as e:
                log("预热或刷新失败（服务继续运行，稍后重试）：%s" % str(e)[:200])
                delay = 30.0
            stop_refresh.wait(delay)

    threading.Thread(target=refresh_loop, name="token-refresh", daemon=True).start()
    log("监听 http://127.0.0.1:%d/v1" % PORT)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        log("收到中断，退出")
    finally:
        stop_refresh.set()
        srv.server_close()


if __name__ == "__main__":
    main()
