/**
 * lib/proxy.js — Zero-dependency pure Node.js OpenAI-compatible proxy for Kaggle Model Proxy.
 *
 * - Accepts KGAT_ API Token from request `Authorization: Bearer KGAT_...` (highest priority,
 *   matches DSH Models UI & credentials injection), or optional fallback resolver / env var.
 * - Exchanges KGAT_ for Kaggle's 2-hour model proxy token and caches it per token digest.
 * - Proactively refreshes tokens before expiry and automatically re-mints once on upstream 401.
 * - Uses native `node:http` / `node:https` with configurable socket idle timeout (default 15 min)
 *   and TCP keep-alive instead of undici's hardcoded 300s bodyTimeout, plus downstream SSE
 *   `: keep-alive` heartbeats so long Kaggle thinking/tool-call pauses do not trigger client timeouts.
 * - Zero-dependency upstream HTTP/HTTPS proxy support (HTTP `CONNECT` tunneling for HTTPS):
 *   explicit `upstreamProxy`/`proxy` config -> `HTTPS_PROXY`/`HTTP_PROXY`/`ALL_PROXY` env vars
 *   -> automatic Windows / macOS OS system proxy detection (with `NO_PROXY` / `ProxyOverride`
 *   and loopback bypass).
 * - Retries transient pre-header network/TLS errors with backoff.
 * - Strips Kaggle's cumulative `usage` field from intermediate SSE frames so client tok/s
 *   metrics stay accurate on streamed turns.
 */
import { execFile } from 'node:child_process';
import crypto from 'node:crypto';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import { Readable } from 'node:stream';
import tls from 'node:tls';
import zlib from 'node:zlib';

export const DEFAULT_KAGGLE_API_BASE = 'https://www.kaggle.com';
export const DEFAULT_USER_AGENT = 'kaggle-api/2.2.5';
export const DEFAULT_PORT = 7871;
export const DEFAULT_HOST = '127.0.0.1';
export const DEFAULT_REFRESH_MARGIN_SEC = 300;
export const DEFAULT_UPSTREAM_TIMEOUT_MS = 900_000;
export const DEFAULT_SSE_HEARTBEAT_MS = 20_000;
export const DEFAULT_TCP_KEEPALIVE_MS = 30_000;
export const DEFAULT_TRANSIENT_RETRIES = 3;
export const DEFAULT_SYSTEM_PROXY_CACHE_MS = 15_000;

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

function decodeContentStream(res) {
  const enc = String(res.headers['content-encoding'] || '').trim().toLowerCase();
  if (!enc || enc === 'identity') return res;
  let decoder;
  if (enc === 'gzip' || enc === 'x-gzip') decoder = zlib.createGunzip();
  else if (enc === 'deflate') decoder = zlib.createInflate();
  else if (enc === 'br') decoder = zlib.createBrotliDecompress();
  else return res;

  res.on('error', (err) => decoder.destroy(err));
  res.pipe(decoder);
  return decoder;
}

async function readStreamToBuffer(stream) {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk);
  }
  return Buffer.concat(chunks);
}

function execFileText(file, args, timeoutMs = 2000) {
  return new Promise((resolve) => {
    try {
      execFile(
        file,
        args,
        {
          timeout: timeoutMs,
          windowsHide: true,
          maxBuffer: 256 * 1024,
        },
        (err, stdout) => {
          if (err || typeof stdout !== 'string') {
            resolve('');
            return;
          }
          resolve(stdout);
        },
      );
    } catch {
      resolve('');
    }
  });
}

function stripIpv6Brackets(host) {
  return host.startsWith('[') && host.endsWith(']') ? host.slice(1, -1) : host;
}

export function isLoopbackHost(hostname) {
  if (!hostname) return false;
  const h = stripIpv6Brackets(String(hostname).trim().toLowerCase());
  return (
    h === 'localhost'
    || h.endsWith('.localhost')
    || h === '::1'
    || h === '0.0.0.0'
    || /^127(?:\.\d{1,3}){3}$/.test(h)
  );
}

export function parseProxyUrl(raw) {
  if (typeof raw !== 'string') return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const withScheme = /^[a-z][a-z0-9+.-]*:\/\//i.test(trimmed) ? trimmed : `http://${trimmed}`;
  let url;
  try {
    url = new URL(withScheme);
  } catch {
    return null;
  }
  if (!url.hostname) return null;
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    return {
      unsupported: true,
      protocol: url.protocol,
      redacted: `${url.protocol}//${url.hostname}${url.port ? `:${url.port}` : ''}`,
    };
  }
  let authHeader = null;
  if (url.username || url.password) {
    const user = decodeURIComponent(url.username);
    const pass = decodeURIComponent(url.password);
    authHeader = `Basic ${Buffer.from(`${user}:${pass}`, 'utf8').toString('base64')}`;
  }
  const hostDisplay = url.hostname.includes(':') && !url.hostname.startsWith('[')
    ? `[${url.hostname}]`
    : url.hostname;
  return {
    unsupported: false,
    url,
    authHeader,
    redacted: `${url.protocol}//${hostDisplay}${url.port ? `:${url.port}` : ''}`,
  };
}

/**
 * Parse Windows Internet Settings `ProxyServer` value into a proxy URL string for targetProtocol.
 * Supports both single-server (`127.0.0.1:7890`) and per-protocol (`http=...;https=...;socks=...`).
 */
export function parseWindowsProxyServer(proxyServer, targetProtocol = 'https:') {
  if (typeof proxyServer !== 'string') return '';
  const trimmed = proxyServer.trim();
  if (!trimmed) return '';
  if (!trimmed.includes('=')) return trimmed;

  const byProto = Object.create(null);
  for (const part of trimmed.split(';')) {
    const eq = part.indexOf('=');
    if (eq <= 0) continue;
    const key = part.slice(0, eq).trim().toLowerCase();
    const val = part.slice(eq + 1).trim();
    if (key && val) byProto[key] = val;
  }
  if (targetProtocol === 'https:') {
    if (byProto.https) return byProto.https;
    if (byProto.http) return byProto.http;
  } else {
    if (byProto.http) return byProto.http;
    if (byProto.https) return byProto.https;
  }
  if (byProto.socks) {
    return /^[a-z][a-z0-9+.-]*:\/\//i.test(byProto.socks) ? byProto.socks : `socks5://${byProto.socks}`;
  }
  return '';
}

export function parseRegQueryOutput(stdout) {
  if (typeof stdout !== 'string' || !stdout.trim()) {
    return { enabled: false, proxyServer: '', proxyOverride: '' };
  }
  const mEnable = stdout.match(/^\s*ProxyEnable\s+REG_DWORD\s+(0x[0-9a-f]+|\d+)/im);
  const enabled = mEnable ? Number(mEnable[1]) !== 0 : false;
  if (!enabled) {
    return { enabled: false, proxyServer: '', proxyOverride: '' };
  }
  const mServer = stdout.match(/^\s*ProxyServer\s+REG_(?:SZ|EXPAND_SZ)\s+(.+?)\s*$/im);
  const mOverride = stdout.match(/^\s*ProxyOverride\s+REG_(?:SZ|EXPAND_SZ)\s+(.+?)\s*$/im);
  return {
    enabled: true,
    proxyServer: mServer ? mServer[1].trim() : '',
    proxyOverride: mOverride ? mOverride[1].trim() : '',
  };
}

export function parseScutilProxyOutput(stdout) {
  if (typeof stdout !== 'string' || !stdout.trim()) {
    return { enabled: false, proxyServer: '', proxyOverride: '' };
  }
  const getVal = (key) => {
    const m = stdout.match(new RegExp(`^\\s*${key}\\s*:\\s*(.+?)\\s*$`, 'm'));
    return m ? m[1].trim() : '';
  };
  const httpsEnabled = getVal('HTTPSEnable') === '1';
  const httpsHost = getVal('HTTPSProxy');
  const httpsPort = getVal('HTTPSPort');
  const httpEnabled = getVal('HTTPEnable') === '1';
  const httpHost = getVal('HTTPProxy');
  const httpPort = getVal('HTTPPort');

  const pairs = [];
  if (httpEnabled && httpHost) pairs.push(`http=${httpHost}${httpPort ? `:${httpPort}` : ''}`);
  if (httpsEnabled && httpsHost) pairs.push(`https=${httpsHost}${httpsPort ? `:${httpsPort}` : ''}`);
  if (pairs.length === 0) {
    return { enabled: false, proxyServer: '', proxyOverride: '' };
  }

  const exceptions = [];
  const exBlock = stdout.match(/ExceptionsList\s*:\s*<array>\s*\{([\s\S]*?)\}/);
  if (exBlock) {
    for (const line of exBlock[1].split(/\r?\n/)) {
      const m = line.match(/^\s*\d+\s*:\s*(.+?)\s*$/);
      if (m && m[1]) exceptions.push(m[1].trim());
    }
  }
  return {
    enabled: true,
    proxyServer: pairs.join(';'),
    proxyOverride: exceptions.join(';'),
  };
}

/**
 * Matches targetUrl against POSIX `NO_PROXY` or Windows `ProxyOverride` bypass patterns.
 */
export function matchesBypassList(targetUrl, bypassRaw) {
  if (!bypassRaw || typeof bypassRaw !== 'string') return false;
  let url;
  try {
    url = targetUrl instanceof URL ? targetUrl : new URL(targetUrl);
  } catch {
    return false;
  }
  const hostname = stripIpv6Brackets(url.hostname.toLowerCase());
  const port = url.port || (url.protocol === 'https:' ? '443' : '80');

  const tokens = bypassRaw.split(/[,;\s]+/).map((s) => s.trim()).filter(Boolean);
  for (const rawRule of tokens) {
    const rule = rawRule.toLowerCase();
    if (rule === '*') return true;
    if (rule === '<local>') {
      if (!hostname.includes('.') && !hostname.includes(':')) return true;
      continue;
    }

    let pattern = rule;
    let rulePort = null;
    if (pattern.startsWith('[')) {
      const close = pattern.indexOf(']');
      if (close > 0) {
        const after = pattern.slice(close + 1);
        if (after.startsWith(':')) rulePort = after.slice(1);
        pattern = pattern.slice(1, close);
      }
    } else {
      const colonIdx = pattern.lastIndexOf(':');
      if (colonIdx > 0 && pattern.indexOf(':') === colonIdx) {
        const maybePort = pattern.slice(colonIdx + 1);
        if (/^\d+$/.test(maybePort)) {
          rulePort = maybePort;
          pattern = pattern.slice(0, colonIdx);
        }
      }
    }
    if (rulePort && rulePort !== port) continue;

    if (pattern.includes('*')) {
      const regexStr = `^${pattern.replace(/[.+?^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*')}$`;
      if (new RegExp(regexStr, 'i').test(hostname)) return true;
      continue;
    }
    if (pattern.startsWith('.')) {
      const bare = pattern.slice(1);
      if (hostname === bare || hostname.endsWith(pattern)) return true;
      continue;
    }
    if (hostname === pattern || hostname.endsWith(`.${pattern}`)) return true;
  }
  return false;
}

async function detectOsSystemProxy(platform = process.platform) {
  if (platform === 'win32') {
    const out = await execFileText('reg.exe', [
      'query',
      'HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings',
    ]);
    return parseRegQueryOutput(out);
  }
  if (platform === 'darwin') {
    const out = await execFileText('scutil', ['--proxy']);
    return parseScutilProxyOutput(out);
  }
  return { enabled: false, proxyServer: '', proxyOverride: '' };
}

function createProxyResolver({
  upstreamProxy = undefined,
  noProxy = undefined,
  useSystemProxy = true,
  env = process.env,
  systemProxyResolver = null,
  systemProxyCacheMs = DEFAULT_SYSTEM_PROXY_CACHE_MS,
  log = () => {},
} = {}) {
  let cachedSys = null;
  let cachedSysAt = 0;
  let lastLoggedDesc = null;
  const warnedUnsupported = new Set();

  function warnUnsupportedOnce(parsed, source) {
    const key = `${source}:${parsed.redacted}`;
    if (warnedUnsupported.has(key)) return;
    warnedUnsupported.add(key);
    log('warn', `Ignoring unsupported ${source} proxy "${parsed.redacted}" (${parsed.protocol}); use an http:// or https:// proxy URL (e.g. http://127.0.0.1:7890)`);
  }

  function logRouteOnce(resolved) {
    const desc = resolved ? `${resolved.redacted} (source=${resolved.source})` : 'direct';
    if (desc !== lastLoggedDesc) {
      lastLoggedDesc = desc;
      log('info', `Upstream route: ${desc}`);
    }
  }

  async function getSystemProxy() {
    const now = Date.now();
    if (cachedSys && now - cachedSysAt < systemProxyCacheMs) {
      return cachedSys;
    }
    const result = typeof systemProxyResolver === 'function'
      ? await systemProxyResolver()
      : await detectOsSystemProxy();
    cachedSys = result || { enabled: false, proxyServer: '', proxyOverride: '' };
    cachedSysAt = now;
    return cachedSys;
  }

  async function resolveForUrl(targetUrlString) {
    let targetUrl;
    try {
      targetUrl = targetUrlString instanceof URL ? targetUrlString : new URL(targetUrlString);
    } catch {
      return null;
    }

    const explicitBypass = typeof noProxy === 'string' ? noProxy : '';
    const envBypass = String(env?.NO_PROXY || env?.no_proxy || '');

    // 1. Explicit upstreamProxy / proxy config (supports 'direct' | 'none' | false to disable all proxies)
    if (upstreamProxy === false) {
      logRouteOnce(null);
      return null;
    }
    if (typeof upstreamProxy === 'string' && upstreamProxy.trim()) {
      const lower = upstreamProxy.trim().toLowerCase();
      if (lower === 'direct' || lower === 'none' || lower === 'false' || lower === 'off') {
        logRouteOnce(null);
        return null;
      }
      if (explicitBypass && matchesBypassList(targetUrl, explicitBypass)) {
        return null;
      }
      const parsed = parseProxyUrl(upstreamProxy);
      if (parsed && !parsed.unsupported) {
        const resolved = { ...parsed, source: 'config' };
        logRouteOnce(resolved);
        return resolved;
      }
      if (parsed?.unsupported) warnUnsupportedOnce(parsed, 'config');
    }

    // Never send loopback targets through ambient env/system proxies.
    if (isLoopbackHost(targetUrl.hostname)) {
      return null;
    }
    if (explicitBypass && matchesBypassList(targetUrl, explicitBypass)) {
      return null;
    }

    // 2. Standard environment variables (HTTPS_PROXY / HTTP_PROXY / ALL_PROXY + NO_PROXY)
    if (!envBypass || !matchesBypassList(targetUrl, envBypass)) {
      const envCandidates = targetUrl.protocol === 'https:'
        ? [env?.HTTPS_PROXY, env?.https_proxy, env?.ALL_PROXY, env?.all_proxy]
        : [env?.HTTP_PROXY, env?.http_proxy, env?.ALL_PROXY, env?.all_proxy];
      for (const raw of envCandidates) {
        if (!raw || !String(raw).trim()) continue;
        const parsed = parseProxyUrl(String(raw));
        if (parsed && !parsed.unsupported) {
          const resolved = { ...parsed, source: 'env' };
          logRouteOnce(resolved);
          return resolved;
        }
        if (parsed?.unsupported) warnUnsupportedOnce(parsed, 'env');
      }
    }

    // 3. OS System Proxy (Windows Internet Settings / macOS scutil)
    if (useSystemProxy) {
      const sys = await getSystemProxy();
      if (sys?.enabled && sys.proxyServer) {
        if (!sys.proxyOverride || !matchesBypassList(targetUrl, sys.proxyOverride)) {
          const chosen = parseWindowsProxyServer(sys.proxyServer, targetUrl.protocol);
          if (chosen) {
            const parsed = parseProxyUrl(chosen);
            if (parsed && !parsed.unsupported) {
              const resolved = { ...parsed, source: 'system' };
              logRouteOnce(resolved);
              return resolved;
            }
            if (parsed?.unsupported) warnUnsupportedOnce(parsed, 'system');
          }
        }
      }
    }

    logRouteOnce(null);
    return null;
  }

  return { resolveForUrl };
}

/**
 * Establish an HTTP CONNECT tunnel socket through an HTTP/HTTPS proxy.
 */
function openConnectTunnel(proxyInfo, targetHost, targetPort, { signal = null, timeoutMs = 30_000 } = {}) {
  return new Promise((resolve, reject) => {
    const proxyUrl = proxyInfo.url;
    const proxyTransport = proxyUrl.protocol === 'https:' ? https : http;
    const proxyPort = proxyUrl.port ? Number(proxyUrl.port) : (proxyUrl.protocol === 'https:' ? 443 : 80);
    const cleanTarget = stripIpv6Brackets(targetHost);
    const authority = cleanTarget.includes(':') ? `[${cleanTarget}]:${targetPort}` : `${cleanTarget}:${targetPort}`;

    const headers = {
      host: authority,
      'proxy-connection': 'Keep-Alive',
    };
    if (proxyInfo.authHeader) {
      headers['proxy-authorization'] = proxyInfo.authHeader;
    }

    let settled = false;
    const connectReq = proxyTransport.request({
      host: stripIpv6Brackets(proxyUrl.hostname),
      port: proxyPort,
      method: 'CONNECT',
      path: authority,
      headers,
      agent: false,
    });

    const onAbort = () => {
      const abortErr = new Error('Request aborted during proxy CONNECT');
      abortErr.name = 'AbortError';
      connectReq.destroy(abortErr);
    };
    const cleanup = () => {
      if (signal) signal.removeEventListener('abort', onAbort);
    };

    if (signal) {
      if (signal.aborted) {
        onAbort();
      } else {
        signal.addEventListener('abort', onAbort, { once: true });
      }
    }

    connectReq.setTimeout(timeoutMs, () => {
      const timeoutErr = new Error(`Upstream proxy CONNECT timeout after ${timeoutMs}ms (${proxyInfo.redacted})`);
      timeoutErr.code = 'ETIMEDOUT';
      connectReq.destroy(timeoutErr);
    });

    connectReq.once('connect', (proxyRes, socket, head) => {
      cleanup();
      if (settled) {
        socket.destroy();
        return;
      }
      if (proxyRes.statusCode !== 200) {
        socket.destroy();
        settled = true;
        reject(new Error(`Upstream proxy CONNECT ${authority} failed with HTTP ${proxyRes.statusCode} (${proxyInfo.redacted})`));
        return;
      }
      if (signal?.aborted) {
        socket.destroy();
        settled = true;
        const abortErr = new Error('Request aborted');
        abortErr.name = 'AbortError';
        reject(abortErr);
        return;
      }
      if (typeof socket.setKeepAlive === 'function') {
        socket.setKeepAlive(true, DEFAULT_TCP_KEEPALIVE_MS);
      }
      if (head && head.length > 0) {
        socket.unshift(head);
      }
      settled = true;
      resolve(socket);
    });

    connectReq.once('error', (err) => {
      cleanup();
      if (!settled) {
        settled = true;
        reject(err);
      }
    });

    connectReq.end();
  });
}

class OneShotTunnelAgent extends https.Agent {
  constructor(connectFn) {
    super({ keepAlive: false });
    this._connectFn = connectFn;
  }

  createConnection() {
    return this._connectFn();
  }
}

/**
 * Native node:http / node:https request with true socket idle timeout (no undici 300s bodyTimeout),
 * TCP keep-alive for long silent streaming pauses, and zero-dependency HTTP/CONNECT proxy tunneling.
 */
async function nodeHttpRequest(urlString, {
  method = 'GET',
  headers = {},
  body = null,
  signal = null,
  idleTimeoutMs = DEFAULT_UPSTREAM_TIMEOUT_MS,
  proxyInfo = null,
  tlsOptions = null,
} = {}) {
  const url = new URL(urlString);
  const targetHostname = stripIpv6Brackets(url.hostname);
  const targetPort = url.port ? Number(url.port) : (url.protocol === 'https:' ? 443 : 80);

  let tunnelSocket = null;
  if (proxyInfo && url.protocol === 'https:') {
    tunnelSocket = await openConnectTunnel(proxyInfo, targetHostname, targetPort, {
      signal,
      timeoutMs: Math.min(idleTimeoutMs, 30_000),
    });
    if (signal?.aborted) {
      tunnelSocket.destroy();
      const abortErr = new Error('Request aborted');
      abortErr.name = 'AbortError';
      throw abortErr;
    }
  }

  return new Promise((resolve, reject) => {
    const reqHeaders = { ...headers };
    let bodyBuf = null;
    if (body !== null && body !== undefined) {
      bodyBuf = Buffer.isBuffer(body) ? body : Buffer.from(String(body), 'utf8');
      if (!Object.keys(reqHeaders).some((k) => k.toLowerCase() === 'content-length')) {
        reqHeaders['content-length'] = String(bodyBuf.length);
      }
    }

    let settled = false;
    let upstreamRes = null;

    const handleResponse = (res) => {
      upstreamRes = res;
      // Keep socket idle timeout active across the entire response body read as well.
      res.setTimeout(idleTimeoutMs, () => {
        const timeoutErr = new Error(`Upstream stream idle timeout after ${idleTimeoutMs}ms`);
        timeoutErr.code = 'ETIMEDOUT';
        res.destroy(timeoutErr);
        req.destroy(timeoutErr);
      });

      const decodedStream = decodeContentStream(res);
      const status = res.statusCode || 0;
      const ok = status >= 200 && status < 300;

      const onSignalAbortAfterHeaders = () => {
        const abortErr = new Error('Client aborted request');
        abortErr.name = 'AbortError';
        decodedStream.destroy(abortErr);
        res.destroy(abortErr);
        req.destroy(abortErr);
      };
      if (signal) {
        if (signal.aborted) {
          onSignalAbortAfterHeaders();
        } else {
          signal.addEventListener('abort', onSignalAbortAfterHeaders, { once: true });
          const cleanupAbort = () => signal.removeEventListener('abort', onSignalAbortAfterHeaders);
          decodedStream.once('close', cleanupAbort);
          decodedStream.once('end', cleanupAbort);
        }
      }

      settled = true;
      resolve({
        status,
        ok,
        getHeader(name) {
          const val = res.headers[String(name).toLowerCase()];
          return Array.isArray(val) ? val.join(', ') : (val ?? null);
        },
        stream: decodedStream,
        async arrayBuffer() {
          return readStreamToBuffer(decodedStream);
        },
        async text() {
          return (await readStreamToBuffer(decodedStream)).toString('utf8');
        },
        async cancel() {
          try { decodedStream.destroy(); } catch {}
          try { res.destroy(); } catch {}
          try { req.destroy(); } catch {}
          if (tunnelSocket && !tunnelSocket.destroyed) {
            try { tunnelSocket.destroy(); } catch {}
          }
          if (tunnelAgent) {
            try { tunnelAgent.destroy(); } catch {}
          }
        },
      });
    };

    let req;
    let tunnelAgent = null;
    if (proxyInfo && url.protocol === 'https:') {
      if (!Object.keys(reqHeaders).some((k) => k.toLowerCase() === 'connection')) {
        reqHeaders.connection = 'close';
      }
      tunnelAgent = new OneShotTunnelAgent(() => tls.connect({
        socket: tunnelSocket,
        host: targetHostname,
        servername: net.isIP(targetHostname) ? undefined : targetHostname,
        ...(tlsOptions || {}),
      }));
      req = https.request(
        url,
        {
          method,
          headers: reqHeaders,
          agent: tunnelAgent,
        },
        handleResponse,
      );
    } else if (proxyInfo && url.protocol === 'http:') {
      const proxyUrl = proxyInfo.url;
      const proxyTransport = proxyUrl.protocol === 'https:' ? https : http;
      const proxyPort = proxyUrl.port ? Number(proxyUrl.port) : (proxyUrl.protocol === 'https:' ? 443 : 80);
      const forwardHeaders = { ...reqHeaders };
      if (!Object.keys(forwardHeaders).some((k) => k.toLowerCase() === 'host')) {
        forwardHeaders.host = url.host;
      }
      if (proxyInfo.authHeader) {
        forwardHeaders['proxy-authorization'] = proxyInfo.authHeader;
      }
      req = proxyTransport.request(
        {
          host: stripIpv6Brackets(proxyUrl.hostname),
          port: proxyPort,
          method,
          path: url.href,
          headers: forwardHeaders,
          agent: false,
        },
        handleResponse,
      );
    } else {
      const transport = url.protocol === 'https:' ? https : http;
      req = transport.request(
        url,
        {
          method,
          headers: reqHeaders,
          ...(url.protocol === 'https:' && tlsOptions ? tlsOptions : {}),
        },
        handleResponse,
      );
    }

    req.on('socket', (socket) => {
      if (typeof socket.setKeepAlive === 'function') {
        socket.setKeepAlive(true, DEFAULT_TCP_KEEPALIVE_MS);
      }
    });

    req.setTimeout(idleTimeoutMs, () => {
      const timeoutErr = new Error(`Upstream idle timeout after ${idleTimeoutMs}ms`);
      timeoutErr.code = 'ETIMEDOUT';
      req.destroy(timeoutErr);
    });

    const onPreHeaderAbort = () => {
      const abortErr = new Error('Request aborted');
      abortErr.name = 'AbortError';
      req.destroy(abortErr);
    };
    if (signal) {
      if (signal.aborted) {
        onPreHeaderAbort();
      } else {
        signal.addEventListener('abort', onPreHeaderAbort, { once: true });
      }
    }

    const cleanupPreHeader = () => {
      if (signal) signal.removeEventListener('abort', onPreHeaderAbort);
    };

    req.on('response', cleanupPreHeader);
    req.on('error', (err) => {
      cleanupPreHeader();
      if (tunnelSocket && !tunnelSocket.destroyed) {
        try { tunnelSocket.destroy(); } catch {}
      }
      if (!settled) {
        settled = true;
        reject(err);
      } else if (upstreamRes && !upstreamRes.destroyed) {
        upstreamRes.destroy(err);
      }
    });

    if (bodyBuf && bodyBuf.length > 0) {
      req.end(bodyBuf);
    } else {
      req.end();
    }
  });
}

async function fetchImplRequest(fetchImpl, urlString, { method = 'GET', headers = {}, body = null, signal = null, idleTimeoutMs = DEFAULT_UPSTREAM_TIMEOUT_MS } = {}) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), idleTimeoutMs);
  const onAbort = () => ctl.abort();
  signal?.addEventListener('abort', onAbort, { once: true });

  try {
    const res = await fetchImpl(urlString, {
      method,
      headers,
      body: body ?? undefined,
      signal: ctl.signal,
    });
    clearTimeout(timer);
    signal?.removeEventListener('abort', onAbort);

    const stream = res.body ? Readable.fromWeb(res.body) : null;
    return {
      status: res.status,
      ok: res.ok,
      getHeader(name) {
        return res.headers?.get?.(name) ?? null;
      },
      stream,
      async arrayBuffer() {
        return Buffer.from(await res.arrayBuffer());
      },
      async text() {
        return res.text();
      },
      async cancel() {
        try { await res.body?.cancel?.(); } catch {}
      },
    };
  } catch (err) {
    clearTimeout(timer);
    signal?.removeEventListener('abort', onAbort);
    throw err;
  }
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
  const upstreamTimeoutMs = Math.max(50, Number(options.upstreamTimeoutMs ?? DEFAULT_UPSTREAM_TIMEOUT_MS));
  const sseHeartbeatMs = Math.max(0, Number(options.sseHeartbeatMs ?? DEFAULT_SSE_HEARTBEAT_MS));
  const transientRetries = Math.max(1, Number(options.transientRetries ?? DEFAULT_TRANSIENT_RETRIES));
  const models = Array.isArray(options.models) && options.models.length > 0 ? [...options.models] : [...DEFAULT_MODELS];
  const customFetchImpl = typeof options.fetchImpl === 'function' ? options.fetchImpl : null;
  const resolveFallbackKgat = typeof options.resolveFallbackKgat === 'function'
    ? options.resolveFallbackKgat
    : async () => process.env.KAGGLE_API_TOKEN || '';
  const log = typeof options.log === 'function' ? options.log : () => {};
  const upstreamProxy = options.upstreamProxy !== undefined ? options.upstreamProxy : options.proxy;
  const useSystemProxy = options.useSystemProxy !== false;
  const tlsOptions = options.tlsOptions ?? null;
  const proxyResolver = createProxyResolver({
    upstreamProxy,
    noProxy: options.noProxy,
    useSystemProxy,
    env: options.env ?? process.env,
    systemProxyResolver: options.systemProxyResolver ?? null,
    systemProxyCacheMs: options.systemProxyCacheMs ?? DEFAULT_SYSTEM_PROXY_CACHE_MS,
    log,
  });

  const doRequest = async (url, reqOpts) => {
    if (customFetchImpl) {
      return fetchImplRequest(customFetchImpl, url, reqOpts);
    }
    const proxyInfo = await proxyResolver.resolveForUrl(url);
    return nodeHttpRequest(url, { ...reqOpts, proxyInfo, tlsOptions });
  };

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
      const res = await doRequest(`${kaggleApiBase}/api/v1/models/proxy/token`, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${kgat}`,
          'content-type': 'application/json',
          accept: 'application/json',
          'user-agent': userAgent,
          'x-kaggle-cli-source': 'benchmarks-auth',
        },
        body: '{}',
        idleTimeoutMs: Math.min(upstreamTimeoutMs, 60_000),
      });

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
      try {
        const res = await doRequest(`${creds.base}/openapi/chat/completions`, {
          method: 'POST',
          headers: {
            authorization: `Bearer ${creds.token}`,
            'content-type': 'application/json',
            accept: stream ? 'text/event-stream' : 'application/json',
            ...(stream ? { 'accept-encoding': 'identity' } : {}),
          },
          body: bodyBytes,
          signal: clientSignal,
          idleTimeoutMs: upstreamTimeoutMs,
        });

        if (res.status === 401 && attempt < transientRetries) {
          log('warn', `Upstream 401, refreshing Kaggle proxy token (attempt ${attempt}/${transientRetries})`);
          await res.cancel();
          creds = await mintProxyToken(kgat, { force: true });
          continue;
        }
        return res;
      } catch (err) {
        if (clientSignal?.aborted) throw err;
        if (err?.code === 'ETIMEDOUT') throw err;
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
          const resolvedProxy = await proxyResolver.resolveForUrl(`${kaggleApiBase}/api/v1/models/proxy/token`);
          const proxyMeta = resolvedProxy
            ? { url: resolvedProxy.redacted, source: resolvedProxy.source }
            : null;
          const leftMin = lastMeta.expMs ? Math.round(((lastMeta.expMs - Date.now()) / 60_000) * 10) / 10 : 0;
          if (lastMeta.base && leftMin > 0) {
            return sendJson(res, 200, { ok: true, base: lastMeta.base, token_left_min: leftMin, proxy: proxyMeta });
          }
          const kgat = await resolveKgatFromRequest(req);
          if (!kgat) {
            return sendJson(res, 503, {
              ok: false,
              proxy: proxyMeta,
              error: 'KAGGLE_API_TOKEN not configured (set your KGAT_ token in DSH Settings -> Models -> Kaggle)',
            });
          }
          return sendJson(res, 200, {
            ok: true,
            status: 'configured-idle',
            proxy: proxyMeta,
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
          const code = Number.isInteger(err?.statusCode)
            ? err.statusCode
            : (err?.code === 'ETIMEDOUT' ? 504 : 502);
          log('warn', `Proxy request failed (model=${model}, status=${code}): ${err?.message || err}`);
          return sendJson(res, code, {
            error: { message: String(err?.message || err) },
          });
        }

        if (!upstreamRes.ok) {
          const errText = await upstreamRes.text();
          log('warn', `Upstream HTTP ${upstreamRes.status} (model=${model}): ${errText.slice(0, 200)}`);
          if (upstreamRes.status === 403 && /User location/i.test(errText)) {
            log('warn', 'Region restriction from Kaggle upstream: ensure www.kaggle.com & mp-staging.kaggle.net route via a supported region proxy (a 2h proxy token minted from a restricted IP may stay cached server-side until expiry)');
          }
          try {
            return sendJson(res, upstreamRes.status, JSON.parse(errText));
          } catch {
            return sendJson(res, upstreamRes.status, { error: { message: errText.slice(0, 600) } });
          }
        }

        if (!stream || !upstreamRes.stream) {
          const buf = await upstreamRes.arrayBuffer();
          res.writeHead(upstreamRes.status, {
            'content-type': upstreamRes.getHeader('content-type') || 'application/json; charset=utf-8',
            'content-length': String(buf.length),
          });
          res.end(buf);
          return;
        }

        if (typeof res.setTimeout === 'function') res.setTimeout(0);
        res.writeHead(upstreamRes.status, {
          'content-type': 'text/event-stream; charset=utf-8',
          'cache-control': 'no-cache',
          'x-accel-buffering': 'no',
          connection: 'close',
        });
        if (typeof res.flushHeaders === 'function') res.flushHeaders();

        let lastWriteAt = Date.now();
        let heartbeatTimer = null;
        if (sseHeartbeatMs > 0) {
          heartbeatTimer = setInterval(() => {
            if (res.writableEnded || res.destroyed) return;
            if (Date.now() - lastWriteAt >= sseHeartbeatMs) {
              res.write(': keep-alive\n\n');
              lastWriteAt = Date.now();
            }
          }, Math.max(25, Math.min(sseHeartbeatMs, 5_000)));
          if (typeof heartbeatTimer.unref === 'function') heartbeatTimer.unref();
        }

        const decoder = new TextDecoder('utf-8');
        let buffer = '';
        try {
          for await (const chunk of upstreamRes.stream) {
            const bytes = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
            buffer += decoder.decode(bytes, { stream: true });
            while (true) {
              const match = /\r?\n\r?\n/.exec(buffer);
              if (!match) break;
              const eventBlock = buffer.slice(0, match.index);
              buffer = buffer.slice(match.index + match[0].length);
              const normalized = normalizeSseEvent(eventBlock);
              if (normalized) {
                res.write(`${normalized}\n\n`);
                lastWriteAt = Date.now();
              }
            }
          }
          buffer += decoder.decode();
          if (buffer.trim()) {
            const normalized = normalizeSseEvent(buffer);
            if (normalized) {
              res.write(`${normalized}\n\n`);
              lastWriteAt = Date.now();
            }
          }
        } catch (err) {
          if (!clientAbort.signal.aborted) {
            log('warn', `Stream interrupted (model=${model}): ${String(err?.message || err).slice(0, 120)}`);
          }
        } finally {
          if (heartbeatTimer) clearInterval(heartbeatTimer);
          await upstreamRes.cancel();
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

  server.requestTimeout = 0;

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
    resolveUpstreamProxy: proxyResolver.resolveForUrl,
  };
}
