# Kaggle Model Proxy 垫片

把 **Kaggle Benchmarks 的模型代理**接成可长期使用的 OpenAI 兼容端点，并附带 **DeepSeek Harness (DSH) Desktop** 自动拉起插件（[`dsh-plugin/`](./dsh-plugin)）。

## 为什么需要这层垫片

Kaggle 的推理代理本身是 OpenAI 协议，但代理 token **只有 2 小时寿命**，且同一用户只能有一枚活跃令牌：

```text
POST https://www.kaggle.com/api/v1/models/proxy/token     (Bearer KGAT_... → 2h token)
  → { token, base_uri: "https://mp-staging.kaggle.net/models", expiry_time }
推理：{base_uri}/openapi/chat/completions                  (Bearer <2h token>)
额度：GET https://www.kaggle.com/api/v1/models/proxy/quota  ($10/天 + $100/月)
```

直接写死 token 到客户端两小时后就会全 401，因此加一层零第三方依赖的本地垫片：

```text
DSH（或任意 OpenAI 兼容客户端）
      ↓  http://127.0.0.1:7871/v1        （本垫片，OpenAI 兼容）
      ↓  https://mp-staging.kaggle.net/models/openapi
```

核心能力：
- 纯 Python 3 标准库实现，零外部依赖；
- 按需换取并提前续期 2h 代理 token，上游 401 自动重换重试；
- 透传 SSE 流式响应，同时剥离 Kaggle 中间帧累加的 `usage`，修复客户端 tok/s 统计虚高问题；
- 针对代理/TUN 隧道引发的 TLS 瞬态 EOF 提供退避重试；
- 启动先绑定端口再后台预热 token，`/livez` 与 `/healthz` 均无阻塞响应。

## 目录结构

| 路径 | 说明 |
|---|---|
| `shim.py` | 垫片服务本体（Python 3，仅用标准库） |
| `config.example.json` | 配置文件模板（复制为 `config.json` 后填入 `KGAT_` Token） |
| `start.cmd` / `stop.cmd` | Windows 后台启停脚本 |
| `dsh-plugin/` | 配套 DSH Desktop 插件（`@local/dsh-kaggle-shim`），随 DSH 启动自动幂等拉起垫片 |

## 快速上手

### 1. 配置本地垫片

复制配置模板并填入你在 [kaggle.com/settings/api](https://www.kaggle.com/settings/api) 生成的新版 Access Token（`KGAT_` 前缀）：

```powershell
Copy-Item config.example.json config.json
# 编辑 config.json，将 kgat 替换为你的 KGAT_ Token
```

> `config.json` 和运行日志 `*.log` 已在 `.gitignore` 中忽略，请勿将真实 Token 提交到版本库。

### 2. 手动启停（任意 OpenAI 兼容客户端通用）

```powershell
# 启动（后台无窗口）
.\start.cmd
# 或直接运行调试
python -u shim.py

# 查看存活与令牌剩余时间
curl http://127.0.0.1:7871/livez
curl http://127.0.0.1:7871/healthz

# 停止
.\stop.cmd
```

客户端将 OpenAI Base URL 配置为 `http://127.0.0.1:7871/v1` 即可（无需额外网关）。

### 3. 作为 DSH Desktop 插件自动随宿主启动（可选）

`dsh-plugin/` 是配套的 DSH Host 插件（`@local/dsh-kaggle-shim`）：

- DSH 启动时先请求 `/healthz`：已在运行则直接复用（幂等），未运行则后台拉起 `shim.py` 并轮询至就绪；
- 默认 `stopOnUnload: false`，DSH 退出后垫片继续驻留，下次启动免冷启动；
- 插件默认自动查找上一级目录的 `shim.py`（也可以在 `dsh-plugin/cordis.patch.yml` 中显式指定 `scriptPath` 和 `workDir`）。

将 `dsh-plugin/` 链接进 DSH profile 并在 `cordis.patch.yml` 配置 OpenAI 兼容 provider 指向 `http://127.0.0.1:7871/v1` 即可，详细配置项见 [`dsh-plugin/docs/DETAIL.md`](./dsh-plugin/docs/DETAIL.md)。

## 模型目录实测记录

获取完整模型列表的官方接口：

```text
GET https://www.kaggle.com/api/v1/benchmarks/models   (Bearer KGAT_...)
  → benchmarkModels[].version.modelProxySlug
```

截至 2026-11 实测，目录共 37 个模型，代理 token 受限于 `kaggle-benchmarks-local` 访问组，其中以下 8 个可用：

| slug | 上下文 | 视觉 | 备注 |
|---|---|---|---|
| `google/gemini-3-flash-preview` | ≥450k（配 1M） | ✅ | 便宜、快 |
| `google/gemini-3.1-flash-lite-preview` | ≥450k（配 1M） | ✅ | 成本最低 |
| `google/gemini-3.5-flash-lite` | 配 1M | ✅ | |
| `google/gemini-3.6-flash` | 配 1M | ✅ | |
| `anthropic/claude-sonnet-5@default` | ≥450k（配 500k） | ✅ | 较贵，注意控制长上下文 |
| `openai/gpt-5.4-nano-2026-03-17` | 272,000（实测） | ✅ | |
| `openai/gpt-oss-120b` | 131,072（实测） | ❌ | 开源 120B |
| `ibm/granite-4.0-h-small` | 40,960（实测） | ❌ | 目录外可用 |

## 实测踩坑说明

1. **SSE 中间帧累加 `usage`（已内置修复）**：Kaggle 代理在流式每一帧都会携带累加的 `usage`，标准 OpenAI 客户端按帧累加会导致吞吐统计暴涨。`shim.py` 在转发时会剥离中间帧的 `usage`，仅保留带 `finish_reason` 或纯 usage 的末帧。
2. **TUN 隧道 TLS 瞬态 EOF（已内置退避重试）**：本机开启 Clash TUN 等代理环境时偶发 `SSL: UNEXPECTED_EOF_WHILE_READING`，垫片在响应头到达前自动退避重试（`transient_retries`，默认 3 次）。
3. **思考内容包装**：推理轨迹以 `<think>...</think>` 形式包在 `content` 字段中返回，需要下游自行解析。
4. **常见报错**：
   - `401`：Kaggle API Token 失效，需在 `kaggle.com/settings/api` 重新生成；
   - `403`：Kaggle 账号未完成手机/身份验证；
   - `404`：Benchmarks 内测未开通，或目标模型不在 `kaggle-benchmarks-local` 访问组中。

## License

[MIT](./LICENSE)
