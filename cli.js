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

const proxy = createKaggleShimServer({
  host,
  port,
  log: (level, ...args) => {
    const ts = new Date().toISOString();
    console[level === 'error' ? 'error' : 'log'](`[${ts}] [kaggle-shim]`, ...args);
  },
});

const bound = await proxy.start();
console.log(`Kaggle Model Proxy listening on http://${bound.host}:${bound.port}/v1`);

for (const sig of ['SIGINT', 'SIGTERM']) {
  process.on(sig, () => {
    proxy.stop().finally(() => process.exit(0));
  });
}
