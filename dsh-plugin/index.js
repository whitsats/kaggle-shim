/**
 * dsh-kaggle-shim —— 让「Kaggle 垫片」随 DSH 启动。
 *
 * # 这个垫片是什么
 *
 * Kaggle Benchmarks 的模型代理只发 **2 小时寿命**的令牌，且同一用户只能有一枚
 * 活跃令牌。`shim.py` 是一个纯标准库的本地小服务（默认 127.0.0.1:7871），负责
 * 自动续那枚令牌，对外暴露一个稳定的 OpenAI 兼容端点 `/v1`。
 *
 * 它是**完全独立**的：直连 Kaggle，不依赖任何别的网关。
 *
 * # 为什么做成插件（而不是开机自启）
 *
 * 用户要的是"DSH 一开，模型就能用"。插件是唯一能表达这个语义的地方：
 * 挂载即起、且能在 Plugins 页里看见它。开机自启做不到"和 DSH 同生命周期"，
 * 还会在不用 DSH 时白占一个进程。
 *
 * # 关键设计：先探测，再启动（幂等）
 *
 * 每次 apply 都先打 `/healthz`：
 *
 *   活着 → 什么都不做（**关键**：DSH 重启/重载插件时不该把已在跑的垫片搞成两份，
 *          而抢同一个端口的那一份会静默失败，排查起来很费劲）
 *   没活 → 拉起进程，然后轮询到就绪
 *
 * 进程用 `unref` + `stdio:'ignore'` 且**不加 `detached`**：既不起黑窗口，
 * DSH 退出后垫片也继续跑（下次 DSH 启动直接复用，少一次冷启动）。
 * 想让它随 DSH 一起退，把 config 的 `stopOnUnload` 设成 true。
 */

import { spawn } from 'node:child_process'
import { existsSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const DEFAULT_WORK_DIR = resolve(dirname(fileURLToPath(import.meta.url)), '..')

/** 默认配置；`cordis.patch.yml` 里的 `config` 会覆盖它们。 */
const DEFAULTS = {
  port: 7871,
  scriptPath: join(DEFAULT_WORK_DIR, 'shim.py'),
  workDir: DEFAULT_WORK_DIR,
  pythonCmd: process.platform === 'win32' ? 'py' : 'python3',
  pythonArgs: process.platform === 'win32' ? ['-3', '-u'] : ['-u'],
  // 冷启动要换 token + 起 HTTP 服务，实测 3~5 秒；给足余量但不无限等。
  startTimeoutMs: 40000,
  // false = DSH 退出后垫片继续跑（下次启动直接复用）
  stopOnUnload: false,
}

/** 版本标记：改动这个文件才会触发 DSH 的 HMR 重载（set_plugin 本身不重建 fiber）。 */
const BUILD = '2026-12-16.1'

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

/** 打一次 /healthz；活着返回响应体，否则 null。 */
async function probe(port, timeoutMs = 1500) {
  const ctl = new AbortController()
  const timer = setTimeout(() => ctl.abort(), timeoutMs)
  try {
    const res = await fetch(`http://127.0.0.1:${port}/healthz`, { signal: ctl.signal })
    if (!res.ok) return null
    return await res.json()
  } catch {
    return null // 连不上就是没活 —— 这是常态，不是错误
  } finally {
    clearTimeout(timer)
  }
}

export function apply(ctx, config) {
  const cfg = { ...DEFAULTS, ...(config ?? {}) }

  // 优先用 DSH 的 logger（会进它的日志体系）；拿不到就回落 console，
  // 免得因为一个日志接口差异就整个插件抛掉。
  const log = (level, ...args) => {
    const lg = ctx?.logger
    const fn = lg?.[level]
    if (typeof fn === 'function') {
      try {
        fn.apply(lg, ['[kaggle-shim]', ...args])
        return
      } catch {
        /* 落到 console */
      }
    }
    ;(console[level] ?? console.log)('[kaggle-shim]', ...args)
  }

  ctx.effect(() => {
    let child = null
    let disposed = false

    log('info', `插件已挂载（build ${BUILD}，端口 ${cfg.port}）`)

    const start = async () => {
      const already = await probe(cfg.port)
      if (already) {
        log('info', `垫片已在运行（端口 ${cfg.port}，token 剩 ${Math.round(already.token_left_min ?? 0)} 分钟）`)
        return
      }

      if (!existsSync(cfg.scriptPath)) {
        log('error', `找不到垫片脚本：${cfg.scriptPath} —— 请在 cordis.patch.yml 里改 scriptPath`)
        return
      }

      log('info', `启动垫片：${cfg.pythonCmd} ${cfg.pythonArgs.join(' ')} ${cfg.scriptPath}`)
      try {
        child = spawn(cfg.pythonCmd, [...cfg.pythonArgs, cfg.scriptPath], {
          cwd: cfg.workDir,
          // ⚠ 千万不要加 `detached: true`（2026-12-16 实测踩坑）：
          //   它设的是 DETACHED_PROCESS，而 MSDN 明确规定 ——
          //   "CREATE_NO_WINDOW ... is ignored if ... used with DETACHED_PROCESS"，
          //   于是 `windowsHide: true` 失效，控制台程序会**弹出一个黑窗口**。
          //   实测：加了 detached 时 python 进程带一个可见的 PseudoConsoleWindow。
          //
          //   去掉 detached 不影响"DSH 退出后垫片继续跑"：Windows 上 Node 不用 job object，
          //   父进程正常退出不会带走子进程；再加上 stdio:'ignore' + unref()，
          //   子进程既不占事件循环、也不继承任何控制台。
          windowsHide: true,
          // 不接管道：垫片自己写 shim.log；接管道还会让 DSH 承担背压。
          stdio: 'ignore',
        })
      } catch (e) {
        log('error', `拉起进程失败：${e?.message ?? e}`)
        return
      }

      child.on('error', (e) => {
        log('error', `垫片进程出错（pythonCmd 是不是不对？）：${e?.message ?? e}`)
      })
      child.unref()

      const deadline = Date.now() + cfg.startTimeoutMs
      while (Date.now() < deadline && !disposed) {
        await sleep(500)
        const h = await probe(cfg.port)
        if (h) {
          log('info', `垫片就绪（端口 ${cfg.port}，token 剩 ${Math.round(h.token_left_min ?? 0)} 分钟，上游 ${h.base ?? '-'}）`)
          return
        }
      }
      if (!disposed) {
        log('warn', `等了 ${cfg.startTimeoutMs / 1000}s 垫片仍未就绪 —— 看 ${cfg.workDir}\\shim.log`)
      }
    }

    start().catch((e) => log('error', `启动流程异常：${e?.message ?? e}`))

    return () => {
      disposed = true
      if (cfg.stopOnUnload && child?.pid) {
        try {
          process.kill(child.pid)
          log('info', `已停止垫片（pid ${child.pid}）`)
        } catch {
          /* 已经退了就算了 */
        }
      }
    }
  })
}
