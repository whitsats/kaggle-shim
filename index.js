/**
 * dsh-kaggle-shim — Pure Node.js Kaggle Model Proxy plugin for DeepSeek Harness (DSH).
 *
 * - Runs an in-process OpenAI-compatible HTTP proxy on 127.0.0.1:7871 bound to DSH's lifecycle.
 * - Paired with `@deepseek-ai/dsh-llm-pi-ai/provider` in `cordis.patch.yml` so installing this
 *   bundle automatically adds the **Kaggle** provider card to DSH Settings -> Models.
 * - Users simply paste their `KGAT_...` token into the Kaggle provider card in DSH Settings;
 *   DSH stores it securely under `KAGGLE_API_TOKEN` and sends it via `Authorization: Bearer`.
 */
import {
  createKaggleShimServer,
  DEFAULT_HOST,
  DEFAULT_MODELS,
  DEFAULT_PORT,
  DEFAULT_REFRESH_MARGIN_SEC,
  DEFAULT_SSE_HEARTBEAT_MS,
  DEFAULT_TRANSIENT_RETRIES,
  DEFAULT_UPSTREAM_TIMEOUT_MS,
} from './lib/proxy.js';

export const name = 'dsh-kaggle-shim';

const DEFAULTS = {
  host: DEFAULT_HOST,
  port: DEFAULT_PORT,
  credentialRef: 'KAGGLE_API_TOKEN',
  refreshMarginSec: DEFAULT_REFRESH_MARGIN_SEC,
  upstreamTimeoutMs: DEFAULT_UPSTREAM_TIMEOUT_MS,
  sseHeartbeatMs: DEFAULT_SSE_HEARTBEAT_MS,
  transientRetries: DEFAULT_TRANSIENT_RETRIES,
  upstreamProxy: undefined,
  proxy: undefined,
  noProxy: undefined,
  useSystemProxy: true,
  models: [...DEFAULT_MODELS],
};

function makeLogger(ctx) {
  return (level, ...args) => {
    const lg = ctx?.logger;
    const fn = lg?.[level];
    if (typeof fn === 'function') {
      try {
        fn.apply(lg, ['[kaggle-shim]', ...args]);
        return;
      } catch {
        /* fallback to console */
      }
    }
    ;(console[level] ?? console.log)('[kaggle-shim]', ...args);
  };
}

async function resolveDshCredential(ctx, refName) {
  try {
    const creds = ctx?.get?.('credentials') ?? ctx?.credentials;
    if (creds && typeof creds.resolve === 'function') {
      const value = await creds.resolve(refName);
      if (typeof value === 'string' && value.trim()) return value.trim();
    }
  } catch {
    /* ignore credential lookup failure; header auth still works */
  }
  return (process.env[refName] || process.env.KAGGLE_API_TOKEN || '').trim();
}

export function apply(ctx, config) {
  const cfg = { ...DEFAULTS, ...(config ?? {}) };
  const log = makeLogger(ctx);

  ctx.effect(() => {
    let disposed = false;
    const proxy = createKaggleShimServer({
      host: cfg.host,
      port: cfg.port,
      refreshMarginSec: cfg.refreshMarginSec,
      upstreamTimeoutMs: cfg.upstreamTimeoutMs,
      sseHeartbeatMs: cfg.sseHeartbeatMs,
      transientRetries: cfg.transientRetries,
      upstreamProxy: cfg.upstreamProxy ?? cfg.proxy,
      noProxy: cfg.noProxy,
      useSystemProxy: cfg.useSystemProxy !== false,
      models: cfg.models,
      resolveFallbackKgat: () => resolveDshCredential(ctx, cfg.credentialRef),
      log,
    });

    proxy.start()
      .then(async ({ host, port }) => {
        if (disposed) {
          proxy.stop().catch(() => {});
          return;
        }
        const detected = await proxy.resolveUpstreamProxy('https://www.kaggle.com/api/v1/models/proxy/token').catch(() => null);
        const routeNote = detected ? `via ${detected.redacted} (${detected.source})` : 'direct';
        log('info', `Kaggle proxy listening on http://${host}:${port}/v1 (in-process, zero Python, upstream ${routeNote})`);
      })
      .catch((err) => {
        if (err?.code === 'EADDRINUSE') {
          log('warn', `Port ${cfg.host}:${cfg.port} is already in use; assuming another kaggle-shim instance is serving it`);
        } else {
          log('error', `Failed to start Kaggle proxy: ${err?.message || err}`);
        }
      });

    return () => {
      disposed = true;
      proxy.stop().catch(() => {});
    };
  });
}
