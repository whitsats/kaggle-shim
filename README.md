# dsh-kaggle-shim

纯 **Node.js 零依赖**的 **Kaggle Model Proxy** 插件，面向 **DeepSeek Harness (DSH)**（同时也支持独立命令行运行，供任意 OpenAI 兼容客户端使用）。

装好插件后，DSH 的 **设置 → 模型** 页会自动出现 **Kaggle** 服务商与 8 个实测模型；你只需填入自己的 `KGAT_` API Token，垫片会随 DSH 启停并在进程内自动续期 Kaggle 的 2 小时代理令牌。

## 为什么需要它

Kaggle Benchmarks 的模型代理本身采用 OpenAI 协议，但有两项限制：

1. 代理令牌仅有 **2 小时寿命**，且同一账号同时仅有一枚活跃令牌；
2. 流式 SSE 响应的**每一帧**都会携带累加的 `usage`，直接接入客户端会导致 token 吞吐速度虚高数倍。

本插件在 DSH 进程内提供一层轻量本地 OpenAI 兼容端点（`http://127.0.0.1:7871/v1`）：

```text
DSH (设置 → 模型 → Kaggle，托管 KAGGLE_API_TOKEN)
  ↓  Authorization: Bearer KGAT_...  →  http://127.0.0.1:7871/v1  (本插件，纯 Node.js 进程内)
  ↓  自动换取/缓存/续期 2h token      →  https://mp-staging.kaggle.net/models/openapi
```

## 特性

- **开箱即用**：通过 DSH 原生 `@deepseek-ai/dsh-llm-pi-ai/provider` 条目自动注入 **Kaggle** 模型服务商，无需手改 `cordis.patch.yml` 或手工创建 `config.json`；
- **纯 Node.js、零依赖、随 DSH 启停**：仅使用 Node.js 22+ 内置 `node:http`、`node:https`、`node:tls`、`node:crypto` 与 `node:zlib`，不需要 Python，不会弹出黑窗口或遗留后台进程；
- **开箱自动走代理（无需强开 TUN）**：内置零依赖 HTTP `CONNECT` 代理隧道，按优先级自动识别 `upstreamProxy` 配置 → `HTTPS_PROXY`/`HTTP_PROXY`/`ALL_PROXY` 环境变量 → **Windows / macOS 系统代理**（自动解析 `NO_PROXY` 与 Windows `ProxyOverride`），避免未开 TUN 时直连受限地区触发 403；
- **长思考 / 大工具调用防超时**：上游改用 `node:https` 原生流式转发（避开 Node `fetch`/undici 默认 300 秒 `bodyTimeout` 限制），支持 TCP Keep-Alive 与 15 分钟空闲超时，并向下游定时发送 SSE `: keep-alive` 心跳；DSH 服务商默认配置 `streamIdleTimeoutMs: 900000`；
- **自动令牌续期与容错**：按 `KGAT_` 摘要缓存 2h 短效令牌，到期前提前刷新，上游 401 自动重换重试，响应头前瞬态网络/TLS 故障自动退避重试；
- **SSE `usage` 规范化**：流式转发时自动剥离中间帧累加 `usage`，仅保留末帧，彻底修复客户端 tok/s 虚高问题；
- **兼容独立使用**：附带 `cli.js`（`kaggle-shim`），非 DSH 客户端也可独立启动使用。

## 安装与使用（DSH）

### 1. 安装插件

```bash
# 从 npm 安装（发布至 npm 后）
dsh plugin --profile desktop add dsh-kaggle-shim

# 或直接从 GitHub 安装
dsh plugin --profile desktop add github:whitsats/kaggle-shim
```

### 2. 填入 Kaggle API Token

1. 在 [kaggle.com/settings/api](https://www.kaggle.com/settings/api) 生成新版 Access Token（`KGAT_` 前缀）；
2. 打开 DSH **设置 → 模型**，找到自动注入的 **Kaggle** 服务商卡片；
3. 将 `KGAT_...` 粘贴进 API Key 输入框并保存，即可直接切换模型开始对话。

> 提示：如果你之前在 `cordis.patch.yml` 中手工配置过旧版 `kaggle` 服务商，可以删除手工配置段，统一交由本插件管理。

## 独立模式（非 DSH 客户端）

任意 OpenAI 兼容客户端都可以直接运行本包作为本地代理：

```bash
# 方式一：通过环境变量提供默认 KGAT_ Token
KAGGLE_API_TOKEN="KGAT_..." npx dsh-kaggle-shim

# 方式二：不设环境变量，由客户端在 API Key 字段直接填写 KGAT_...（通过 Authorization: Bearer 透传）
npx dsh-kaggle-shim
```

将客户端的 Base URL 设为 `http://127.0.0.1:7871/v1` 即可。

## 预置模型清单（实测可用）

截至 2026-11 实测，Kaggle Benchmarks 代理目录共 37 个模型，令牌受限于 `kaggle-benchmarks-local` 访问组，其中以下 8 个可用（已默认预置在 Kaggle 服务商中）：

| Model ID | 上下文 | 视觉 | 说明 |
|---|---:|:---:|---|
| `anthropic/claude-sonnet-5@default` | 500k | ✅ | 能力强、单价较高，注意长上下文成本 |
| `google/gemini-3.6-flash` | 1M | ✅ | 综合性价比高 |
| `google/gemini-3.5-flash-lite` | 1M | ✅ | 轻量快速 |
| `google/gemini-3-flash-preview` | 1M | ✅ | 便宜、快 |
| `google/gemini-3.1-flash-lite-preview` | 1M | ✅ | 成本最低 |
| `openai/gpt-5.4-nano-2026-03-17` | 272k | ✅ | |
| `openai/gpt-oss-120b` | 131k | ❌ | 开源 120B |
| `ibm/granite-4.0-h-small` | 40k | ❌ | 目录外可用 |

## 已知说明与常见报错

- **401**：`KGAT_` Token 无效或过期，请到 [kaggle.com/settings/api](https://www.kaggle.com/settings/api) 重新生成；
- **403**：常见有两种原因：
  1. 返回 `User location "CN" is not supported for this model/API`：说明请求走了受限地区直连。v1.0.2 起垫片会自动走系统代理 / `HTTPS_PROXY`（也支持在 `cordis.patch.yml` 的 `kaggle-shim` 配置段里显式指定 `upstreamProxy: http://127.0.0.1:7890`）。注意：若此前直连已换出 2 小时代理令牌，Kaggle 服务端可能会在 2 小时内继续复用那枚绑定了受限地区的令牌，需等其过期后走代理重签；
  2. 换 token 阶段报 403：Kaggle 账号缺少手机号/身份验证；
- **404**：Benchmarks 内测尚未开通，或所选模型不在当前访问组内；
- **思考内容与工具调用速度说明**：Kaggle 上游代理（`mp-staging.kaggle.net`）在 OpenAI 兼容模式下不会流式下发 thinking 增量，也会把 `tool_calls` 参数在服务端攒完后最后一刻整包吐出。因此纯文本步的 `tok/s` 为真实吞吐，而密集工具调用步在客户端统计出的 `tok/s` 可能偏高（属上游行为）；单次写超大文件时建议调低思考强度（如 `Medium`/`Low`）或分步写入。

## 开发与测试

```bash
npm run check       # 语法校验
npm test            # 运行内置单测与端到端 mock 测试
npm run pack:check  # 预览 npm 发包清单
```

## License

[MITNC-1.0](./LICENSE)
