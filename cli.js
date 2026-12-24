#!/usr/bin/env node
/**
 * cli.js — Standalone OpenAI-compatible Kaggle Model Proxy server (for non-DSH clients).
 *
 * Usage:
 *   KAGGLE_API_TOKEN=KGAT_... node cli.js
 *   # or pass Authorization: Bearer KGAT_... per request
 */
import { createKaggleShimServer, DEFAULT_PORT } from './lib/proxy.js';

const port = Number(process.env.KAGGLE_SHIM_PORT || DEFAULT_PORT);
const host = process.env.KAGGLE_SHIM_HOST || '127.0.0.1';
const upstreamProxy = process.env.KAGGLE_SHIM_PROXY || undefined;
const useSystemProxy = process.env.KAGGLE_SHIM_USE_SYSTEM_PROXY !== '0'
  && process.env.KAGGLE_SHIM_USE_SYSTEM_PROXY !== 'false';

const proxy = createKaggleShimServer({
  host,
  port,
  upstreamProxy,
  useSystemProxy,
  log: (level, ...args) => {
    const ts = new Date().toISOString();
    console[level === 'error' ? 'error' : 'log'](`[${ts}] [kaggle-shim]`, ...args);
  },
});

const bound = await proxy.start();
const detected = await proxy.resolveUpstreamProxy('https://www.kaggle.com/api/v1/models/proxy/token').catch(() => null);
const routeNote = detected ? `via ${detected.redacted} (${detected.source})` : 'direct';
console.log(`Kaggle Model Proxy listening on http://${bound.host}:${bound.port}/v1 (upstream ${routeNote})`);

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    proxy.stop().finally(() => process.exit(0));
  });
}
