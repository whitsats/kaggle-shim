# Kaggle 垫片（DSH 插件）

随 DSH 启动本地垫片，让它替你把 Kaggle 那枚 **2 小时寿命**的模型代理令牌续下去。

## 它解决什么

Kaggle Benchmarks 的模型代理有两个硬限制：

1. 令牌只有 **2 小时**寿命；
2. 同一用户**只能有一枚**活跃令牌（新的一发，旧的就废）。

所以任何客户端都不能直接拿它当 provider —— 每两小时就要手动换一次令牌。
`shim.py` 把这件事包起来：它自己续令牌，对外暴露一个**稳定的** OpenAI 兼容端点。

## 装了什么

- **Host 插件**：DSH 启动时打一次 `/healthz`；没活就把 `shim.py` 拉起来，然后轮询到就绪。
- 它**不**随 DSH 退出而停止（`stopOnUnload: false`）：下次 DSH 启动直接复用已在跑的垫片，
  省一次冷启动。改成 `true` 就会跟着 DSH 一起退。

## 配置

在 `cordis.patch.yml` 的 `config` 里改：

| 键 | 默认 | 说明 |
|---|---|---|
| `port` | `7871` | 垫片监听端口 |
| `scriptPath` | `../shim.py`（自动推导） | 垫片脚本路径，分开部署时可手动覆写 |
| `workDir` | `..`（自动推导） | 工作目录（`config.json` 与 `shim.log` 在这里） |
| `pythonCmd` | `py` | Python 启动器（用 `py` 而不是 `python`，换 Python 版本不用改配置） |
| `pythonArgs` | `["-3", "-u"]` | `-u` 关缓冲，日志实时落盘 |
| `startTimeoutMs` | `40000` | 等就绪的上限 |
| `stopOnUnload` | `false` | DSH 退出时是否停掉垫片 |

## 垫片自己的配置

`<path-to-kaggle-shim>\config.json`（可从仓库根目录的 `config.example.json` 复制）：

```json
{
  "port": 7871,
  "kgat": "KGAT_…",
  "refresh_margin_sec": 300,
  "upstream_timeout_sec": 300,
  "models": ["anthropic/claude-sonnet-5@default", "…"]
}
```

`kgat` 在 [kaggle.com/settings/api](https://www.kaggle.com/settings/api) 生成（新版 Access Token，
`KGAT_` 前缀）。它是长效的 —— 只有垫片换来的那枚代理令牌是 2 小时。

`models` 决定 `/v1/models` 里暴露哪些模型。

## 排查

```powershell
# 垫片活着吗
curl http://127.0.0.1:7871/healthz

# 日志（垫片自己写的）
Get-Content .\shim.log -Tail 30
```

DSH 侧看插件日志里的 `[kaggle-shim]` 前缀那几行。

**403** = Kaggle 账号缺手机号/身份验证；**404** = Benchmarks beta 没开通，或该模型不在
`kaggle-benchmarks-local` 访问组里（令牌被限制在这个组）。
