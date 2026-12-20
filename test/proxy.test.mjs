import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createKaggleShimServer, normalizeSseEvent } from '../lib/proxy.js';
import { apply } from '../index.js';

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
