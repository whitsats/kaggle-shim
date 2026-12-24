# Kaggle 模型代理（DSH 插件）

开箱即用的 DeepSeek Harness (DSH) 模型服务商插件：**安装插件 → 在模型设置页填入 `KGAT_` Key → 直接对话**。

## 工作方式

1. **自动注入服务商**：通过 DSH 原生 `@deepseek-ai/dsh-llm-pi-ai/provider` 条目，安装后自动在 **设置 → 模型** 中出现 **Kaggle** 服务商卡片（含 8 个实测可用模型）。
2. **界面填 Key，无需手工改配置**：在 **设置 → 模型 → Kaggle** 卡片中填入从 [kaggle.com/settings/api](https://www.kaggle.com/settings/api) 获取的 `KGAT_` Token，DSH 会安全写入自身凭证库（`KAGGLE_API_TOKEN`）。
3. **纯 Node.js 随 DSH 启停**：插件在 DSH 宿主进程内直接启动本地代理（默认 `127.0.0.1:7871`），**无需 Python、无需后台常驻脚本**；DSH 启动即监听，退出即关闭。
4. **自动续期、防超时与 SSE 修正**：
   - 自动拿你的 `KGAT_` Token 换取 Kaggle 2 小时短效代理令牌并在过期前提前续期；
   - 上游 401 自动重换重试；TLS/网络瞬态故障自动退避重试；
   - 上游采用原生 `node:https` 流式转发（15 分钟空闲超时 + TCP Keep-Alive）并定时下发 SSE `: keep-alive` 心跳，同时将 DSH 服务商的 `streamIdleTimeoutMs` 放宽至 15 分钟，避免长思考/大工具调用在 5 分钟时被本地误掐断；
   - 自动识别系统代理（Windows/macOS）与 `HTTPS_PROXY`/`HTTP_PROXY` 环境变量，通过原生 HTTP `CONNECT` 隧道访问 Kaggle 上游，无需强开 TUN；
   - 流式转发时自动剥离 Kaggle 中间帧累加的 `usage`。

## 排查

```powershell
# 查看进程内垫片是否存活
curl http://127.0.0.1:7871/livez
curl http://127.0.0.1:7871/healthz
```

- **401**：`KGAT_` Token 无效或未填写，前往 [kaggle.com/settings/api](https://www.kaggle.com/settings/api) 重新生成后填入 DSH **设置 → 模型 → Kaggle**。
- **403**：若返回 `User location "..." is not supported for this model/API`，请确认系统代理或 `HTTPS_PROXY` 指向可用地区节点（可通过 `curl http://127.0.0.1:7871/healthz` 查看 `proxy` 字段确认当前生效代理；若此前曾直连签出 2 小时令牌，需待其过期后经代理重签）；若是换令牌阶段 403，则为 Kaggle 账号尚未完成手机号/身份验证。
- **404**：Benchmarks 内测未开通，或该模型不在 `kaggle-benchmarks-local` 访问组中。
