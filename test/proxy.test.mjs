import test from 'node:test';
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import {
  createKaggleShimServer,
  isLoopbackHost,
  matchesBypassList,
  normalizeSseEvent,
  parseProxyUrl,
  parseRegQueryOutput,
  parseScutilProxyOutput,
  parseWindowsProxyServer,
} from '../lib/proxy.js';
import { apply } from '../index.js';

/**
 * Generates an ephemeral self-signed X.509 certificate for 127.0.0.1 in pure Node.js
 * (no external openssl binary, no hardcoded private key in source).
 */
function createEphemeralLocalhostCert() {
  const { publicKey, privateKey } = crypto.generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
  const spki = publicKey.export({ type: 'spki', format: 'der' });

  const derLen = (len) => {
    if (len < 0x80) return Buffer.from([len]);
    const bytes = [];
    let n = len;
    while (n > 0) { bytes.unshift(n & 0xff); n >>= 8; }
    return Buffer.from([0x80 | bytes.length, ...bytes]);
  };
  const tlv = (tag, content) => {
    const body = Buffer.isBuffer(content) ? content : Buffer.concat(content);
    return Buffer.concat([Buffer.from([tag]), derLen(body.length), body]);
  };
  const oid = (nums) => {
    const out = [nums[0] * 40 + nums[1]];
    for (let i = 2; i < nums.length; i++) {
      let v = nums[i];
      const enc = [v & 0x7f];
      while ((v >>= 7) > 0) enc.unshift(0x80 | (v & 0x7f));
      out.push(...enc);
    }
    return tlv(0x06, Buffer.from(out));
  };
  const intBuf = (bytes) => {
    const b = Buffer.from(bytes);
    return tlv(0x02, b[0] & 0x80 ? Buffer.concat([Buffer.from([0]), b]) : b);
  };
  const bitStr = (b) => tlv(0x03, Buffer.concat([Buffer.from([0]), b]));
  const utcTime = (d) => {
    const pad = (n) => String(n).padStart(2, '0');
    const s = `${String(d.getUTCFullYear()).slice(-2)}${pad(d.getUTCMonth() + 1)}${pad(d.getUTCDate())}${pad(d.getUTCHours())}${pad(d.getUTCMinutes())}${pad(d.getUTCSeconds())}Z`;
    return tlv(0x17, Buffer.from(s, 'ascii'));
  };

  const sigAlg = tlv(0x30, [oid([1, 2, 840, 10045, 4, 3, 2])]); // ecdsa-with-SHA256
  const cnAttr = tlv(0x30, [oid([2, 5, 4, 3]), tlv(0x0c, Buffer.from('127.0.0.1', 'utf8'))]);
  const name = tlv(0x30, [tlv(0x31, [cnAttr])]);
  const validity = tlv(0x30, [
    utcTime(new Date(Date.now() - 60_000)),
    utcTime(new Date(Date.now() + 86_400_000)),
  ]);
  // BasicConstraints (CA:TRUE, critical) + SubjectAltName (IP 127.0.0.1, DNS localhost)
  const bcExt = tlv(0x30, [
    oid([2, 5, 29, 19]),
    tlv(0x01, Buffer.from([0xff])),
    tlv(0x04, tlv(0x30, [tlv(0x01, Buffer.from([0xff]))])),
  ]);
  const sanVal = tlv(0x30, [
    tlv(0x87, Buffer.from([127, 0, 0, 1])),
    tlv(0x82, Buffer.from('localhost', 'ascii')),
  ]);
  const sanExt = tlv(0x30, [oid([2, 5, 29, 17]), tlv(0x04, sanVal)]);
  const extensions = tlv(0xa3, [tlv(0x30, [bcExt, sanExt])]);

  const tbs = tlv(0x30, [
    tlv(0xa0, [intBuf([2])]), // v3
    intBuf(crypto.randomBytes(8)),
    sigAlg,
    name,
    validity,
    name,
    spki,
    extensions,
  ]);
  const sig = crypto.sign('sha256', tbs, privateKey);
  const certDer = tlv(0x30, [tbs, sigAlg, bitStr(sig)]);
  const b64 = certDer.toString('base64').match(/.{1,64}/g).join('\n');
  return {
    cert: `-----BEGIN CERTIFICATE-----\n${b64}\n-----END CERTIFICATE-----\n`,
    key: privateKey.export({ type: 'pkcs8', format: 'pem' }),
  };
}

test('normalizeSseEvent strips cumulative usage on intermediate chunks but preserves final chunks', () => {
  const mid = 'data: {"id":"1","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}],"usage":{"completion_tokens":10}}';
  const midOut = normalizeSseEvent(mid);
  const midObj = JSON.parse(midOut.slice(6));
  assert.equal(Object.hasOwn(midObj, 'usage'), false);
  assert.equal(midObj.choices[0].delta.content, 'hi');

  const final = 'data: {"id":"1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"completion_tokens":42}}';
  assert.equal(normalizeSseEvent(final), final);

  const usageOnly = 'data: {"id":"1","choices":[],"usage":{"completion_tokens":42}}';
  assert.equal(normalizeSseEvent(usageOnly), usageOnly);

  assert.equal(normalizeSseEvent('data: [DONE]'), 'data: [DONE]');
});

test('proxy exchanges KGAT token, caches it, retries on 401, and normalizes SSE stream', async () => {
  let mintCalls = 0;
  let chatCalls = 0;

  const mockUpstream = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const c of req) chunks.push(c);

    if (req.url === '/api/v1/models/proxy/token') {
      mintCalls += 1;
      assert.equal(req.headers.authorization, 'Bearer KGAT_test_secret_123');
      const token = mintCalls === 1 ? 'short_tok_1' : 'short_tok_2';
      const exp = new Date(Date.now() + 7200_000).toISOString();
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        token,
        baseUri: `http://127.0.0.1:${upstreamPort}/models`,
        expiryTime: exp,
      }));
      return;
    }

    if (req.url === '/models/openapi/chat/completions') {
      chatCalls += 1;
      // Simulate first token expiring -> 401 -> shim should re-mint and retry with short_tok_2
      if (chatCalls === 1) {
        assert.equal(req.headers.authorization, 'Bearer short_tok_1');
        res.writeHead(401, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: { message: 'token expired' } }));
        return;
      }
      assert.equal(req.headers.authorization, 'Bearer short_tok_2');
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      if (body.stream) {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.write('data: {"id":"c1","choices":[{"index":0,"delta":{"content":"Hello"},"finish_reason":null}],"usage":{"completion_tokens":5}}\n\n');
        res.write('data: {"id":"c1","choices":[{"index":0,"delta":{"content":"!"},"finish_reason":"stop"}],"usage":{"completion_tokens":8}}\n\n');
        res.write('data: [DONE]\n\n');
        res.end();
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ id: 'ok', choices: [{ message: { role: 'assistant', content: 'pong' } }] }));
      return;
    }

    res.writeHead(404);
    res.end();
  });

  await new Promise((r) => mockUpstream.listen(0, '127.0.0.1', r));
  const upstreamPort = mockUpstream.address().port;

  const shim = createKaggleShimServer({
    port: 0,
    kaggleApiBase: `http://127.0.0.1:${upstreamPort}`,
    resolveFallbackKgat: async () => '',
  });
  const bound = await shim.start();

  try {
    // 1. /livez & /v1/models
    const livez = await fetch(`http://127.0.0.1:${bound.port}/livez`).then((r) => r.json());
    assert.equal(livez.ok, true);

    const models = await fetch(`http://127.0.0.1:${bound.port}/v1/models`).then((r) => r.json());
    assert.equal(models.object, 'list');
    assert.ok(models.data.length >= 8);

    // 2. Missing KGAT returns 401
    const noAuth = await fetch(`http://127.0.0.1:${bound.port}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'google/gemini-3.6-flash', messages: [] }),
    });
    assert.equal(noAuth.status, 401);

    // 3. Streaming chat triggers 401 refresh and strips intermediate usage
    const streamRes = await fetch(`http://127.0.0.1:${bound.port}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer KGAT_test_secret_123',
      },
      body: JSON.stringify({ model: 'google/gemini-3.6-flash', stream: true, messages: [] }),
    });
    assert.equal(streamRes.status, 200);
    const sseText = await streamRes.text();
    const dataFrames = sseText
      .split('\n\n')
      .map((b) => b.trim())
      .filter((b) => b.startsWith('data:') && b !== 'data: [DONE]')
      .map((b) => JSON.parse(b.slice(5).trim()));

    assert.equal(dataFrames.length, 2);
    assert.equal(Object.hasOwn(dataFrames[0], 'usage'), false);
    assert.equal(dataFrames[1].usage.completion_tokens, 8);
    assert.equal(mintCalls, 2);
    assert.equal(chatCalls, 2);

    // 4. Subsequent non-streaming call reuses cached short_tok_2 (no extra mint)
    const nonStream = await fetch(`http://127.0.0.1:${bound.port}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer KGAT_test_secret_123',
      },
      body: JSON.stringify({ model: 'google/gemini-3.6-flash', stream: false, messages: [] }),
    }).then((r) => r.json());
    assert.equal(nonStream.choices[0].message.content, 'pong');
    assert.equal(mintCalls, 2);
    assert.equal(chatCalls, 3);
  } finally {
    await shim.stop();
    await new Promise((r) => mockUpstream.close(r));
  }
});

test('DSH plugin apply() mounts and cleanly disposes server via ctx.effect', async () => {
  let disposeFn = null;
  const fakeCtx = {
    effect(fn) {
      disposeFn = fn();
    },
    get() {
      return null;
    },
    logger: { info() {}, warn() {}, error() {} },
  };

  // Pick a free ephemeral port
  const probe = http.createServer();
  await new Promise((r) => probe.listen(0, '127.0.0.1', r));
  const freePort = probe.address().port;
  await new Promise((r) => probe.close(r));

  apply(fakeCtx, { port: freePort });
  await new Promise((r) => setTimeout(r, 120));

  const livez = await fetch(`http://127.0.0.1:${freePort}/livez`).then((r) => r.json());
  assert.equal(livez.ok, true);

  assert.equal(typeof disposeFn, 'function');
  disposeFn();
  await new Promise((r) => setTimeout(r, 120));

  await assert.rejects(() => fetch(`http://127.0.0.1:${freePort}/livez`));
});

test('emits SSE keep-alive heartbeats during long silent upstream pauses and preserves tool_calls', async () => {
  const mockUpstream = http.createServer(async (req, res) => {
    for await (const _ of req) { /* drain */ }

    if (req.url === '/api/v1/models/proxy/token') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        token: 'short_tok_hb',
        baseUri: `http://127.0.0.1:${upstreamPort}/models`,
        expiryTime: new Date(Date.now() + 7200_000).toISOString(),
      }));
      return;
    }

    if (req.url === '/models/openapi/chat/completions') {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.write('data: {"id":"tc1","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":""}],"usage":{"completion_tokens":2}}\n\n');
      // Simulate silent upstream thinking + buffered tool_call pause
      setTimeout(() => {
        res.write('data: {"id":"tc1","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"write","arguments":"{\\"path\\":\\"a.html\\"}"}}]},"finish_reason":""}]}\n\n');
        res.write('data: {"id":"tc1","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":"stop"}],"usage":{"completion_tokens":500}}\n\n');
        res.write('data: [DONE]\n\n');
        res.end();
      }, 220);
      return;
    }

    res.writeHead(404);
    res.end();
  });

  await new Promise((r) => mockUpstream.listen(0, '127.0.0.1', r));
  const upstreamPort = mockUpstream.address().port;

  const shim = createKaggleShimServer({
    port: 0,
    kaggleApiBase: `http://127.0.0.1:${upstreamPort}`,
    sseHeartbeatMs: 60,
    upstreamTimeoutMs: 5_000,
    resolveFallbackKgat: async () => '',
  });
  const bound = await shim.start();

  try {
    const res = await fetch(`http://127.0.0.1:${bound.port}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer KGAT_hb_test',
      },
      body: JSON.stringify({ model: 'anthropic/claude-sonnet-5@default', stream: true, messages: [] }),
    });
    assert.equal(res.status, 200);
    const sseText = await res.text();
    assert.match(sseText, /: keep-alive\n\n/, 'expected SSE keep-alive heartbeat comment');
    const dataFrames = sseText
      .split('\n\n')
      .map((b) => b.trim())
      .filter((b) => b.startsWith('data:') && b !== 'data: [DONE]')
      .map((b) => JSON.parse(b.slice(5).trim()));

    assert.equal(dataFrames.length, 3);
    assert.equal(Object.hasOwn(dataFrames[0], 'usage'), false);
    assert.equal(dataFrames[1].choices[0].delta.tool_calls[0].function.name, 'write');
    assert.equal(dataFrames[2].usage.completion_tokens, 500);
  } finally {
    await shim.stop();
    await new Promise((r) => mockUpstream.close(r));
  }
});

test('enforces upstream idle timeout and returns 504 on pre-header hang without retrying timeout', async () => {
  let chatAttempts = 0;
  const pendingRes = [];

  const mockUpstream = http.createServer(async (req, res) => {
    for await (const _ of req) { /* drain */ }

    if (req.url === '/api/v1/models/proxy/token') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        token: 'short_tok_to',
        baseUri: `http://127.0.0.1:${upstreamPort}/models`,
        expiryTime: new Date(Date.now() + 7200_000).toISOString(),
      }));
      return;
    }

    if (req.url === '/models/openapi/chat/completions') {
      chatAttempts += 1;
      pendingRes.push(res);
      // Intentionally never respond to trigger idle timeout
      return;
    }

    res.writeHead(404);
    res.end();
  });

  await new Promise((r) => mockUpstream.listen(0, '127.0.0.1', r));
  const upstreamPort = mockUpstream.address().port;

  const shim = createKaggleShimServer({
    port: 0,
    kaggleApiBase: `http://127.0.0.1:${upstreamPort}`,
    upstreamTimeoutMs: 150,
    transientRetries: 3,
    resolveFallbackKgat: async () => '',
  });
  const bound = await shim.start();

  try {
    const res = await fetch(`http://127.0.0.1:${bound.port}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer KGAT_to_test',
      },
      body: JSON.stringify({ model: 'anthropic/claude-sonnet-5@default', stream: true, messages: [] }),
    });
    assert.equal(res.status, 504);
    assert.equal(chatAttempts, 1);
  } finally {
    for (const r of pendingRes) { try { r.destroy(); } catch {} }
    await shim.stop();
    await new Promise((r) => mockUpstream.close(r));
  }
});

test('proxy helpers parse URLs, Windows/macOS system proxy output, and bypass rules', () => {
  const p1 = parseProxyUrl('127.0.0.1:7890');
  assert.equal(p1.unsupported, false);
  assert.equal(p1.redacted, 'http://127.0.0.1:7890');
  assert.equal(p1.authHeader, null);

  const p2 = parseProxyUrl('http://alice:s%40cret@proxy.example.com:8080');
  assert.equal(p2.redacted, 'http://proxy.example.com:8080');
  assert.equal(p2.authHeader, `Basic ${Buffer.from('alice:s@cret').toString('base64')}`);

  const p3 = parseProxyUrl('socks5://127.0.0.1:7890');
  assert.equal(p3.unsupported, true);
  assert.equal(p3.protocol, 'socks5:');

  assert.equal(parseWindowsProxyServer('127.0.0.1:7890', 'https:'), '127.0.0.1:7890');
  assert.equal(parseWindowsProxyServer('http=127.0.0.1:7890;https=127.0.0.1:7891;socks=127.0.0.1:7892', 'https:'), '127.0.0.1:7891');
  assert.equal(parseWindowsProxyServer('http=127.0.0.1:7890;socks=127.0.0.1:7892', 'https:'), '127.0.0.1:7890');

  const regEnabled = parseRegQueryOutput(`
HKEY_CURRENT_USER\\Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings
    ProxyEnable    REG_DWORD    0x1
    ProxyServer    REG_SZ    127.0.0.1:7890
    ProxyOverride    REG_SZ    *zhihu.com;localhost;*.local;127.*;<local>
`);
  assert.equal(regEnabled.enabled, true);
  assert.equal(regEnabled.proxyServer, '127.0.0.1:7890');
  assert.match(regEnabled.proxyOverride, /localhost/);

  const regDisabled = parseRegQueryOutput(`
    ProxyEnable    REG_DWORD    0x0
    ProxyServer    REG_SZ    127.0.0.1:7890
`);
  assert.equal(regDisabled.enabled, false);

  const scutil = parseScutilProxyOutput(`
<dictionary> {
  ExceptionsList : <array> {
    0 : *.local
    1 : 169.254/16
  }
  HTTPEnable : 1
  HTTPPort : 7890
  HTTPProxy : 127.0.0.1
  HTTPSEnable : 1
  HTTPSPort : 7891
  HTTPSProxy : 127.0.0.1
}
`);
  assert.equal(scutil.enabled, true);
  assert.equal(parseWindowsProxyServer(scutil.proxyServer, 'https:'), '127.0.0.1:7891');
  assert.equal(scutil.proxyOverride, '*.local;169.254/16');

  assert.equal(isLoopbackHost('127.0.0.1'), true);
  assert.equal(isLoopbackHost('localhost'), true);
  assert.equal(isLoopbackHost('[::1]'), true);
  assert.equal(isLoopbackHost('www.kaggle.com'), false);

  assert.equal(matchesBypassList('https://www.zhihu.com/', '*zhihu.com;localhost;*.local;127.*'), true);
  assert.equal(matchesBypassList('https://api.internal.local/', '*.local'), true);
  assert.equal(matchesBypassList('http://intranet/path', '<local>'), true);
  assert.equal(matchesBypassList('https://mp-staging.kaggle.net/models', '*zhihu.com;localhost;*.local;127.*;<local>'), false);
  assert.equal(matchesBypassList('https://mp-staging.kaggle.net/models', '.kaggle.net'), true);
});

test('proxy resolution follows precedence: config > env > system > direct, and respects bypasses', async () => {
  const sysResolver = async () => ({
    enabled: true,
    proxyServer: '127.0.0.1:7890',
    proxyOverride: 'localhost;*.local;127.*',
  });

  // 1. System proxy used when no config or env proxy is set
  const shimSys = createKaggleShimServer({
    port: 0,
    env: {},
    systemProxyResolver: sysResolver,
  });
  const rSys = await shimSys.resolveUpstreamProxy('https://mp-staging.kaggle.net/models/openapi/chat/completions');
  assert.equal(rSys?.redacted, 'http://127.0.0.1:7890');
  assert.equal(rSys?.source, 'system');
  // Loopback always bypassed for ambient system proxy
  assert.equal(await shimSys.resolveUpstreamProxy('http://127.0.0.1:9999/test'), null);

  // 2. Env HTTPS_PROXY overrides system proxy, NO_PROXY bypasses it
  const shimEnv = createKaggleShimServer({
    port: 0,
    env: { HTTPS_PROXY: 'http://127.0.0.1:8888', NO_PROXY: 'kaggle.net' },
    systemProxyResolver: sysResolver,
  });
  const rEnvKaggleCom = await shimEnv.resolveUpstreamProxy('https://www.kaggle.com/api/v1/models/proxy/token');
  assert.equal(rEnvKaggleCom?.redacted, 'http://127.0.0.1:8888');
  assert.equal(rEnvKaggleCom?.source, 'env');
  // NO_PROXY skips env proxy, falls through to system proxy unless system also overrides
  const rEnvBypass = await shimEnv.resolveUpstreamProxy('https://mp-staging.kaggle.net/models');
  assert.equal(rEnvBypass?.source, 'system');

  // 3. Explicit upstreamProxy overrides env and system; 'direct' disables all
  const shimCfg = createKaggleShimServer({
    port: 0,
    upstreamProxy: 'http://127.0.0.1:9999',
    env: { HTTPS_PROXY: 'http://127.0.0.1:8888' },
    systemProxyResolver: sysResolver,
  });
  const rCfg = await shimCfg.resolveUpstreamProxy('https://mp-staging.kaggle.net/models');
  assert.equal(rCfg?.redacted, 'http://127.0.0.1:9999');
  assert.equal(rCfg?.source, 'config');

  const shimDirect = createKaggleShimServer({
    port: 0,
    upstreamProxy: 'direct',
    env: { HTTPS_PROXY: 'http://127.0.0.1:8888' },
    systemProxyResolver: sysResolver,
  });
  assert.equal(await shimDirect.resolveUpstreamProxy('https://mp-staging.kaggle.net/models'), null);

  // 4. Unsupported socks5 env proxy logs warning and falls back cleanly without throwing
  const warnings = [];
  const shimSocks = createKaggleShimServer({
    port: 0,
    env: { ALL_PROXY: 'socks5://127.0.0.1:1080' },
    useSystemProxy: false,
    log: (level, ...args) => { if (level === 'warn') warnings.push(args.join(' ')); },
  });
  assert.equal(await shimSocks.resolveUpstreamProxy('https://www.kaggle.com/'), null);
  assert.ok(warnings.some((w) => w.includes('socks5:')));
});

test('tunnels HTTPS upstream requests via HTTP CONNECT proxy with Proxy-Authorization and SSE streaming', async () => {
  const { cert, key } = createEphemeralLocalhostCert();
  const connectTargets = [];
  const proxyAuthSeen = [];

  // Mock HTTPS upstream (both token endpoint and SSE chat endpoint)
  const httpsUpstream = https.createServer({ cert, key }, async (req, res) => {
    for await (const _ of req) { /* drain */ }
    if (req.url === '/api/v1/models/proxy/token') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        token: 'short_tok_tls',
        baseUri: `https://127.0.0.1:${upstreamPort}/models`,
        expiryTime: new Date(Date.now() + 7200_000).toISOString(),
      }));
      return;
    }
    if (req.url === '/models/openapi/chat/completions') {
      assert.equal(req.headers.authorization, 'Bearer short_tok_tls');
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.write('data: {"id":"tls1","choices":[{"index":0,"delta":{"content":"via-proxy"},"finish_reason":null}],"usage":{"completion_tokens":3}}\n\n');
      res.write('data: {"id":"tls1","choices":[{"index":0,"delta":{"content":"!"},"finish_reason":"stop"}],"usage":{"completion_tokens":5}}\n\n');
      res.write('data: [DONE]\n\n');
      res.end();
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((r) => httpsUpstream.listen(0, '127.0.0.1', r));
  const upstreamPort = httpsUpstream.address().port;

  // Mock HTTP CONNECT proxy requiring Basic auth
  const expectedAuth = `Basic ${Buffer.from('user1:pass1').toString('base64')}`;
  const activeProxySockets = new Set();
  const mockProxy = http.createServer((_req, res) => {
    res.writeHead(405);
    res.end();
  });
  mockProxy.on('connect', (req, clientSocket, head) => {
    connectTargets.push(req.url);
    proxyAuthSeen.push(req.headers['proxy-authorization']);
    if (req.headers['proxy-authorization'] !== expectedAuth) {
      clientSocket.write('HTTP/1.1 407 Proxy Authentication Required\r\n\r\n');
      clientSocket.destroy();
      return;
    }
    activeProxySockets.add(clientSocket);
    clientSocket.once('close', () => activeProxySockets.delete(clientSocket));
    const [host, portStr] = req.url.split(':');
    const serverSocket = net.connect(Number(portStr), host, () => {
      activeProxySockets.add(serverSocket);
      serverSocket.once('close', () => activeProxySockets.delete(serverSocket));
      clientSocket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      if (head && head.length > 0) serverSocket.write(head);
      serverSocket.pipe(clientSocket);
      clientSocket.pipe(serverSocket);
    });
    serverSocket.on('error', () => clientSocket.destroy());
    clientSocket.on('error', () => serverSocket.destroy());
  });
  await new Promise((r) => mockProxy.listen(0, '127.0.0.1', r));
  const proxyPort = mockProxy.address().port;

  const shim = createKaggleShimServer({
    port: 0,
    kaggleApiBase: `https://127.0.0.1:${upstreamPort}`,
    upstreamProxy: `http://user1:pass1@127.0.0.1:${proxyPort}`,
    tlsOptions: { ca: cert },
    resolveFallbackKgat: async () => '',
  });
  const bound = await shim.start();

  try {
    // /healthz exposes redacted proxy URL (without credentials!)
    const health = await fetch(`http://127.0.0.1:${bound.port}/healthz`).then((r) => r.json());
    assert.deepEqual(health.proxy, { url: `http://127.0.0.1:${proxyPort}`, source: 'config' });

    const res = await fetch(`http://127.0.0.1:${bound.port}/v1/chat/completions`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: 'Bearer KGAT_connect_test',
      },
      body: JSON.stringify({ model: 'google/gemini-3.6-flash', stream: true, messages: [] }),
    });
    assert.equal(res.status, 200);
    const sseText = await res.text();
    const frames = sseText
      .split('\n\n')
      .map((b) => b.trim())
      .filter((b) => b.startsWith('data:') && b !== 'data: [DONE]')
      .map((b) => JSON.parse(b.slice(5).trim()));

    assert.equal(frames.length, 2);
    assert.equal(frames[0].choices[0].delta.content, 'via-proxy');
    assert.equal(Object.hasOwn(frames[0], 'usage'), false);
    assert.equal(frames[1].usage.completion_tokens, 5);
    assert.equal(connectTargets.length, 2);
    assert.ok(connectTargets.every((t) => t === `127.0.0.1:${upstreamPort}`));
    assert.ok(proxyAuthSeen.every((a) => a === expectedAuth));
  } finally {
    await shim.stop();
    for (const s of activeProxySockets) { try { s.destroy(); } catch {} }
    mockProxy.closeAllConnections?.();
    httpsUpstream.closeAllConnections?.();
    await new Promise((r) => mockProxy.close(r));
    await new Promise((r) => httpsUpstream.close(r));
  }
});

test('forwards HTTP upstream requests via HTTP proxy and surfaces proxy CONNECT auth errors as 502', async () => {
  const seenProxyUrls = [];
  const mockUpstream = http.createServer(async (req, res) => {
    for await (const _ of req) { /* drain */ }
    if (req.url === '/api/v1/models/proxy/token') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        token: 'short_tok_http_proxy',
        baseUri: `http://127.0.0.1:${upstreamPort}/models`,
        expiryTime: new Date(Date.now() + 7200_000).toISOString(),
      }));
      return;
    }
    if (req.url === '/models/openapi/chat/completions') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ id: 'ok', choices: [{ message: { role: 'assistant', content: 'via-http-proxy' } }] }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((r) => mockUpstream.listen(0, '127.0.0.1', r));
  const upstreamPort = mockUpstream.address().port;

  const mockProxy = http.createServer((req, res) => {
    seenProxyUrls.push(req.url);
    const target = new URL(req.url);
    const forwardReq = http.request(
      {
        host: target.hostname,
        port: Number(target.port || 80),
        method: req.method,
        path: `${target.pathname}${target.search}`,
        headers: { ...req.headers, host: target.host },
      },
      (upRes) => {
        res.writeHead(upRes.statusCode || 502, upRes.headers);
        upRes.pipe(res);
      },
    );
    forwardReq.on('error', (err) => {
      res.writeHead(502);
      res.end(err.message);
    });
    req.pipe(forwardReq);
  });
  mockProxy.on('connect', (_req, clientSocket) => {
    clientSocket.write('HTTP/1.1 407 Proxy Authentication Required\r\n\r\n');
    clientSocket.destroy();
  });
  await new Promise((r) => mockProxy.listen(0, '127.0.0.1', r));
  const proxyPort = mockProxy.address().port;

  const shimHttp = createKaggleShimServer({
    port: 0,
    kaggleApiBase: `http://127.0.0.1:${upstreamPort}`,
    upstreamProxy: `http://127.0.0.1:${proxyPort}`,
    resolveFallbackKgat: async () => '',
  });
  const shimBadConnect = createKaggleShimServer({
    port: 0,
    kaggleApiBase: `https://127.0.0.1:${upstreamPort}`,
    upstreamProxy: `http://127.0.0.1:${proxyPort}`,
    transientRetries: 1,
    resolveFallbackKgat: async () => '',
  });
  const [b1, b2] = await Promise.all([shimHttp.start(), shimBadConnect.start()]);

  try {
    const okRes = await fetch(`http://127.0.0.1:${b1.port}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer KGAT_http_proxy' },
      body: JSON.stringify({ model: 'google/gemini-3.6-flash', stream: false, messages: [] }),
    });
    assert.equal(okRes.status, 200);
    const okJson = await okRes.json();
    assert.equal(okJson.choices[0].message.content, 'via-http-proxy');
    assert.equal(seenProxyUrls.length, 2);
    assert.ok(seenProxyUrls[0].startsWith(`http://127.0.0.1:${upstreamPort}/`));

    const badRes = await fetch(`http://127.0.0.1:${b2.port}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer KGAT_bad_connect' },
      body: JSON.stringify({ model: 'google/gemini-3.6-flash', stream: false, messages: [] }),
    });
    assert.equal(badRes.status, 502);
    const badJson = await badRes.json();
    assert.match(badJson.error.message, /CONNECT.*407/i);
  } finally {
    await Promise.all([shimHttp.stop(), shimBadConnect.stop()]);
    await new Promise((r) => mockProxy.close(r));
    await new Promise((r) => mockUpstream.close(r));
  }
});
