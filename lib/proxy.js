/**
 * lib/proxy.js — Zero-dependency pure Node.js OpenAI-compatible proxy for Kaggle Model Proxy.
 *
 * - Accepts KGAT_ API Token from request `Authorization: Bearer KGAT_...` (highest priority,
 *   matches DSH Models UI & credentials injection), or optional fallback resolver / env var.
 * - Exchanges KGAT_ for Kaggle's 2-hour model proxy token and caches it per token digest.
 * - Proactively refreshes tokens before expiry and automatically re-mints once on upstream 401.
 * - Retries transient pre-header network/TLS errors with backoff.
 * - Strips Kaggle's cumulative `usage` field from intermediate SSE frames so client tok/s
 *   metrics stay accurate.
 */
import crypto from 'node:crypto';
import http from 'node:http';

export const DEFAULT_KAGGLE_API_BASE = 'https://www.kaggle.com';
export const DEFAULT_USER_AGENT = 'kaggle-api/2.2.5';
export const DEFAULT_PORT = 7871;
export const DEFAULT_HOST = '127.0.0.1';
export const DEFAULT_REFRESH_MARGIN_SEC = 300;
export const DEFAULT_UPSTREAM_TIMEOUT_MS = 300_000;
export const DEFAULT_TRANSIENT_RETRIES = 3;

export const DEFAULT_MODELS = Object.freeze([
  'anthropic/claude-sonnet-5@default',
  'google/gemini-3.6-flash',
  'google/gemini-3.5-flash-lite',
  'google/gemini-3-flash-preview',
  'google/gemini-3.1-flash-lite-preview',
  'openai/gpt-5.4-nano-2026-03-17',
  'openai/gpt-oss-120b',
  'ibm/granite-4.0-h-small',
]);

const PLACEHOLDER_TOKENS = new Set([
  '',
  'KGAT_YOUR_KAGGLE_API_TOKEN_HERE',
  'KGAT_...',
  'KGAT_…',
]);

export function isValidKgat(token) {
  if (typeof token !== 'string') return false;
  const trimmed = token.trim();
  return Boolean(trimmed) && !PLACEHOLDER_TOKENS.has(trimmed);
}

export function extractBearerToken(authHeader) {
  if (typeof authHeader !== 'string') return '';
  const m = authHeader.match(/^\s*Bearer\s+(.+?)\s*$/i);
  return m ? m[1].trim() : '';
}

export function parseIsoTimestampMs(ts) {
  if (!ts) return 0;
  const s = String(ts).trim();
  // Normalize >3 fractional digits (e.g. .3869352Z) cleanly for JS Date.parse
  const normalized = s.replace(/(\.\d{3})\d+/, '$1');
  const ms = Date.parse(normalized);
  return Number.isFinite(ms) ? ms : 0;
}

/**
 * Normalize a single raw SSE event block (without trailing \n\n).
 * Strips `usage` from intermediate streaming chunks while keeping final chunks
 * (those with `finish_reason` or pure usage chunks with empty `choices`).
 */
export function normalizeSseEvent(eventText) {
  const lines = eventText.split(/\r?\n/);
  const dataLines = [];
  for (const line of lines) {
    if (line.startsWith('data:')) {
      dataLines.push(line.slice(5).trim());
    }
  }
  if (dataLines.length !== 1) return eventText;
  const payload = dataLines[0];
  if (!payload || payload === '[DONE]') return eventText;

  let obj;
  try {
    obj = JSON.parse(payload);
  } catch {
    return eventText;
  }
  if (!obj || typeof obj !== 'object' || Array.isArray(obj) || !Object.hasOwn(obj, 'usage')) {
    return eventText;
  }
  const choices = Array.isArray(obj.choices) ? obj.choices : [];
  const finished = choices.some((c) => Boolean(c && c.finish_reason));
  const usageOnly = choices.length === 0;
  if (finished || usageOnly) return eventText;

  delete obj.usage;
  return `data: ${JSON.stringify(obj)}`;
}

function sha256Short(value) {
  return crypto.createHash('sha256').update(value).digest('hex').slice(0, 16);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function readRequestBody(req, maxBytes = 64 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on('data', (chunk) => {
      total += chunk.length;
      if (total > maxBytes) {
        req.destroy();
        reject(new Error(`Request body exceeds ${maxBytes} bytes`));
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function sendJson(res, statusCode, payload) {
  const body = Buffer.from(JSON.stringify(payload), 'utf8');
  res.writeHead(statusCode, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': String(body.length),
    'cache-control': 'no-store',
  });
  res.end(body);
}

/**
 * Create an in-process Kaggle Model Proxy HTTP server.
 */
export function createKaggleShimServer(options = {}) {
  const host = options.host || DEFAULT_HOST;
  const port = Number.isInteger(options.port) ? options.port : Number(options.port ?? DEFAULT_PORT);
  const kaggleApiBase = String(options.kaggleApiBase || DEFAULT_KAGGLE_API_BASE).replace(/\/+$/, '');
  const userAgent = options.userAgent || DEFAULT_USER_AGENT;
  const refreshMarginMs = Math.max(0, Number(options.refreshMarginSec ?? DEFAULT_REFRESH_MARGIN_SEC) * 1000);
  const upstreamTimeoutMs = Math.max(1000, Number(options.upstreamTimeoutMs ?? DEFAULT_UPSTREAM_TIMEOUT_MS));
  const transientRetries = Math.max(1, Number(options.transientRetries ?? DEFAULT_TRANSIENT_RETRIES));
  const models = Array.isArray(options.models) && options.models.length > 0 ? [...options.models] : [...DEFAULT_MODELS];
  const fetchImpl = options.fetchImpl || globalThis.fetch;
  const resolveFallbackKgat = typeof options.resolveFallbackKgat === 'function'
    ? options.resolveFallbackKgat
    : async () => process.env.KAGGLE_API_TOKEN || '';
  const log = typeof options.log === 'function' ? options.log : () => {};

  /** @type {Map<string, { token: string, base: string, expMs: number }>} */
  const tokenCache = new Map();
  /** @type {Map<string, Promise<{ token: string, base: string, expMs: number }>>} */
  const inflightMints = new Map();
  let lastMeta = { base: null, expMs: 0, lastError: null };

  async function resolveKgatFromRequest(req) {
    const headerTok = extractBearerToken(req.headers.authorization);
    if (isValidKgat(headerTok)) return headerTok;
    const fallback = await resolveFallbackKgat();
    if (isValidKgat(fallback)) return fallback.trim();
    return '';
  }

  async function mintProxyToken(kgat, { force = false } = {}) {
    const cacheKey = sha256Short(kgat);
    const now = Date.now();
    const cached = tokenCache.get(cacheKey);
    if (!force && cached && cached.expMs - now > refreshMarginMs) {
      return cached;
    }

    if (!force && inflightMints.has(cacheKey)) {
      return inflightMints.get(cacheKey);
    }

    const work = (async () => {
      const reason = force ? 'force' : (cached ? 'expiring' : 'initial');
      log('info', `Exchanging Kaggle proxy token (${reason})`);
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), Math.min(upstreamTimeoutMs, 60_000));
      let res;
      try {
        res = await fetchImpl(`${kaggleApiBase}/api/v1/models/proxy/token`, {
          method: 'POST',
          headers: {
            authorization: `Bearer ${kgat}`,
            'content-type': 'application/json',
            accept: 'application/json',
            'user-agent': userAgent,
            'x-kaggle-cli-source': 'benchmarks-auth',
          },
          body: '{}',
          signal: ctl.signal,
        });
      } finally {
        clearTimeout(timer);
      }

      const rawText = await res.text();
      if (!res.ok) {
        const hints = {
          401: 'Invalid Kaggle API Token (regenerate a KGAT_ token at kaggle.com/settings/api)',
          403: 'Kaggle account requires phone/identity verification (kaggle.com/settings)',
          404: 'Kaggle Benchmarks model proxy beta is not enabled for this account',
        };
        const hint = hints[res.status] || '';
        const err = new Error(`Kaggle token exchange failed (HTTP ${res.status})${hint ? `: ${hint}` : ''}`);
        err.statusCode = res.status;
        err.responseBody = rawText.slice(0, 600);
        lastMeta = { ...lastMeta, lastError: err.message };
        log('warn', `${err.message} ${rawText.slice(0, 200)}`);
        throw err;
      }

      let data;
      try {
        data = JSON.parse(rawText);
      } catch {
        throw new Error(`Invalid JSON from Kaggle token endpoint: ${rawText.slice(0, 200)}`);
      }
      const token = String(data.token || '');
      const base = String(data.baseUri || data.base_uri || '').replace(/\/+$/, '');
      const expMs = parseIsoTimestampMs(data.expiryTime || data.expiry_time);
      if (!token || !base) {
        throw new Error(`Missing token or baseUri in Kaggle response: ${rawText.slice(0, 200)}`);
      }

      const entry = { token, base, expMs };
      tokenCache.set(cacheKey, entry);
      lastMeta = { base, expMs, lastError: null };
      const leftMin = expMs ? ((expMs - Date.now()) / 60_000).toFixed(1) : '?';
      log('info', `Kaggle proxy token ready (base=${base}, ttl=${leftMin}m)`);
      return entry;
    })();

    inflightMints.set(cacheKey, work);
    try {
      return await work;
    } finally {
      if (inflightMints.get(cacheKey) === work) {
        inflightMints.delete(cacheKey);
      }
    }
  }

  async function forwardChatCompletions(kgat, bodyBytes, stream, clientSignal) {
    let creds = await mintProxyToken(kgat, { force: false });

    for (let attempt = 1; attempt <= transientRetries; attempt++) {
      const ctl = new AbortController();
      const timer = setTimeout(() => ctl.abort(), upstreamTimeoutMs);
      const onClientAbort = () => ctl.abort();
      clientSignal?.addEventListener('abort', onClientAbort, { once: true });

      try {
        const res = await fetchImpl(`${creds.base}/openapi/chat/completions`, {
          method: 'POST',
          headers: {
            authorization: `Bearer ${creds.token}`,
            'content-type': 'application/json',
            accept: stream ? 'text/event-stream' : 'application/json',
          },
          body: bodyBytes,
          signal: ctl.signal,
        });

        clearTimeout(timer);
        clientSignal?.removeEventListener('abort', onClientAbort);

        if (res.status === 401 && attempt < transientRetries) {
          log('warn', `Upstream 401, refreshing Kaggle proxy token (attempt ${attempt}/${transientRetries})`);
          try { await res.body?.cancel(); } catch {}
          creds = await mintProxyToken(kgat, { force: true });
          continue;
        }
        return res;
      } catch (err) {
        clearTimeout(timer);
        clientSignal?.removeEventListener('abort', onClientAbort);

        if (clientSignal?.aborted) throw err;
        if (attempt < transientRetries) {
          log('warn', `Transient upstream failure (${attempt}/${transientRetries}), retrying: ${String(err?.message || err).slice(0, 120)}`);
          await sleep(Math.min(600 * attempt, 2000));
          continue;
        }
        throw err;
      }
    }
    throw new Error('Unreachable retry termination');
  }

  const server = http.createServer(async (req, res) => {
    const pathname = (req.url || '/').split('?')[0].replace(/\/+$/, '') || '/';

    try {
      if (req.method === 'GET') {
        if (pathname === '/livez') {
          return sendJson(res, 200, { ok: true, service: 'dsh-kaggle-shim' });
        }

        if (pathname === '/healthz' || pathname === '/health') {
          const leftMin = lastMeta.expMs ? Math.round(((lastMeta.expMs - Date.now()) / 60_000) * 10) / 10 : 0;
          if (lastMeta.base && leftMin > 0) {
            return sendJson(res, 200, { ok: true, base: lastMeta.base, token_left_min: leftMin });
          }
          const kgat = await resolveKgatFromRequest(req);
          if (!kgat) {
            return sendJson(res, 503, {
              ok: false,
              error: 'KAGGLE_API_TOKEN not configured (set your KGAT_ token in DSH Settings -> Models -> Kaggle)',
            });
          }
          return sendJson(res, 200, {
            ok: true,
            status: 'configured-idle',
            last_error: lastMeta.lastError,
          });
        }

        if (pathname.endsWith('/models')) {
          return sendJson(res, 200, {
            object: 'list',
            data: models.map((id) => ({ id, object: 'model', owned_by: 'kaggle' })),
          });
        }

        return sendJson(res, 404, { error: { message: `not found: ${pathname}` } });
      }

      if (req.method === 'POST') {
        if (!pathname.endsWith('/chat/completions')) {
          return sendJson(res, 404, { error: { message: `not found: ${pathname}` } });
        }

        const rawBody = await readRequestBody(req);
        let parsed;
        try {
          parsed = rawBody.length > 0 ? JSON.parse(rawBody.toString('utf8')) : {};
        } catch (err) {
          return sendJson(res, 400, { error: { message: `Invalid JSON body: ${err.message}` } });
        }

        const kgat = await resolveKgatFromRequest(req);
        if (!kgat) {
          return sendJson(res, 401, {
            error: {
              message: 'Missing Kaggle API Token (KGAT_...). Configure it in DSH Settings -> Models -> Kaggle.',
              type: 'authentication_error',
            },
          });
        }

        const stream = Boolean(parsed.stream);
        const model = String(parsed.model || '');
        const clientAbort = new AbortController();
        res.on('close', () => {
          if (!res.writableEnded) clientAbort.abort();
        });

        let upstreamRes;
        try {
          upstreamRes = await forwardChatCompletions(kgat, rawBody, stream, clientAbort.signal);
        } catch (err) {
          const code = Number.isInteger(err?.statusCode) ? err.statusCode : 502;
          log('warn', `Proxy request failed (model=${model}, status=${code}): ${err?.message || err}`);
          return sendJson(res, code, {
            error: { message: String(err?.message || err) },
          });
        }

        if (!upstreamRes.ok) {
          const errText = await upstreamRes.text();
          log('warn', `Upstream HTTP ${upstreamRes.status} (model=${model}): ${errText.slice(0, 200)}`);
          try {
            return sendJson(res, upstreamRes.status, JSON.parse(errText));
          } catch {
            return sendJson(res, upstreamRes.status, { error: { message: errText.slice(0, 600) } });
          }
        }

        if (!stream || !upstreamRes.body) {
          const buf = Buffer.from(await upstreamRes.arrayBuffer());
          res.writeHead(upstreamRes.status, {
            'content-type': upstreamRes.headers.get('content-type') || 'application/json; charset=utf-8',
            'content-length': String(buf.length),
          });
          res.end(buf);
          return;
        }

        res.writeHead(upstreamRes.status, {
          'content-type': 'text/event-stream; charset=utf-8',
          'cache-control': 'no-cache',
          connection: 'close',
        });

        const decoder = new TextDecoder('utf-8');
        let buffer = '';
        const reader = upstreamRes.body.getReader();
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });
            while (true) {
              const match = /\r?\n\r?\n/.exec(buffer);
              if (!match) break;
              const eventBlock = buffer.slice(0, match.index);
              buffer = buffer.slice(match.index + match[0].length);
              const normalized = normalizeSseEvent(eventBlock);
              if (normalized) {
                res.write(`${normalized}\n\n`);
              }
            }
          }
          buffer += decoder.decode();
          if (buffer.trim()) {
            const normalized = normalizeSseEvent(buffer);
            if (normalized) res.write(`${normalized}\n\n`);
          }
        } catch (err) {
          if (!clientAbort.signal.aborted) {
            log('warn', `Stream interrupted (model=${model}): ${String(err?.message || err).slice(0, 120)}`);
          }
        } finally {
          try { reader.releaseLock(); } catch {}
          if (!res.writableEnded) res.end();
        }
        return;
      }

      return sendJson(res, 405, { error: { message: `method not allowed: ${req.method}` } });
    } catch (err) {
      log('error', `Unhandled proxy error: ${err?.message || err}`);
      if (!res.headersSent) {
        sendJson(res, 500, { error: { message: String(err?.message || err) } });
      } else if (!res.writableEnded) {
        res.end();
      }
    }
  });

  function start() {
    return new Promise((resolve, reject) => {
      const onError = (err) => {
        server.off('listening', onListening);
        reject(err);
      };
      const onListening = () => {
        server.off('error', onError);
        const addr = server.address();
        resolve({ host, port: typeof addr === 'object' && addr ? addr.port : port });
      };
      server.once('error', onError);
      server.once('listening', onListening);
      server.listen(port, host);
    });
  }

  function stop() {
    return new Promise((resolve) => {
      if (!server.listening) {
        resolve();
        return;
      }
      server.close(() => resolve());
      if (typeof server.closeAllConnections === 'function') {
        server.closeAllConnections();
      }
    });
  }

  return {
    server,
    start,
    stop,
    tokenCache,
    mintProxyToken,
  };
}
