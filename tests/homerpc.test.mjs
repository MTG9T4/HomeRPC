// Offline: fake upstreams, no network.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { WebSocketServer } from 'ws';
import { Bucket, Pool } from '../src/pool.mjs';
import { TxCache } from '../src/cache.mjs';
import { Gateway } from '../src/gateway.mjs';
import { allowed, gate, start } from '../src/server.mjs';
import { until } from './helpers.mjs';

const sleep = ms => new Promise(r => setTimeout(r, ms));
async function fakeRpc(handler) {
  const calls = [];
  const srv = http.createServer((req, res) => {
    let b = '';
    req.on('data', c => { b += c; });
    req.on('end', async () => {
      const m = JSON.parse(b);
      calls.push(m.method);
      const out = await handler(m);
      res.writeHead(out.status || 200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(out.status ? out.body : { jsonrpc: '2.0', id: m.id, ...out }));
    });
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${srv.address().port}`, calls, close: () => srv.close() };
}
const up = (name, url, history = true) => ({ name, url, rps: 1000, methodRps: 1000, burst: 1000, history });
const tmp = () => mkdtempSync(join(tmpdir(), 'homerpc-'));
const old = () => Math.floor(Date.now() / 1000) - 3600;

test('bucket refuses past its burst and refills with time', () => {
  let t = 0;
  const b = new Bucket(2, 2, () => t);
  b.spend(); b.spend();
  assert.equal(b.ready(), false);
  t = 500;
  assert.equal(b.ready(), true);
});

test('a 429 moves the call to the other upstream, without retrying the limited one', async () => {
  const a = await fakeRpc(() => ({ status: 429, body: { error: { code: 429, message: 'Too many requests' } } }));
  const b = await fakeRpc(() => ({ result: 7 }));
  const p = new Pool([up('a', a.url), up('b', b.url)]);
  assert.deepEqual(await p.call('getSlot', []), { result: 7 });
  assert.deepEqual(await p.call('getSlot', []), { result: 7 });
  assert.equal(a.calls.length, 1);
  a.close(); b.close();
});

test('a refusal blocks that method on that upstream only', async () => {
  const a = await fakeRpc(() => ({ status: 403, body: { error: { code: -32602, message: 'Indexed requests require a personal token.' } } }));
  const b = await fakeRpc(() => ({ result: 'ok' }));
  const p = new Pool([up('a', a.url), up('b', b.url)]);
  assert.equal((await p.call('getTokenLargestAccounts', [])).result, 'ok');
  await p.call('getTokenLargestAccounts', []);
  assert.equal(a.calls.length, 1);
  a.close(); b.close();
});

test('history calls never go to a short-history upstream while a history one lives', async () => {
  const short = await fakeRpc(() => ({ result: [] }));
  const full = await fakeRpc(() => ({ result: [{ signature: 's' }] }));
  const p = new Pool([up('short', short.url, false), up('full', full.url, true)]);
  for (let i = 0; i < 5; i++) assert.equal((await p.call('getSignaturesForAddress', ['x'])).result.length, 1);
  assert.equal(short.calls.length, 0);
  short.close(); full.close();
});

test('null from a short-history upstream is checked against a history upstream', async () => {
  const short = await fakeRpc(() => ({ result: null }));
  const full = await fakeRpc(() => ({ result: { slot: 1 } }));
  const p = new Pool([up('short', short.url, false), up('full', full.url, true)]);
  p.upstreams[1].lastUsed = Date.now();   // short goes first
  assert.deepEqual(await p.call('getTransaction', ['s']), { result: { slot: 1 } });
  short.close(); full.close();
});

test('a real RPC error is passed through, not retried', async () => {
  const a = await fakeRpc(() => ({ error: { code: -32602, message: 'Invalid param' } }));
  const b = await fakeRpc(() => ({ result: 1 }));
  const p = new Pool([up('a', a.url), up('b', b.url)]);
  p.upstreams[1].lastUsed = Date.now();
  assert.equal((await p.call('getBalance', ['x'])).error.message, 'Invalid param');
  assert.equal(b.calls.length, 0);
  a.close(); b.close();
});

test('one connection reset is retried for reads, but never for a send', async () => {
  let reset = true;
  const calls = [];
  const srv = http.createServer((req, res) => {
    let b = '';
    req.on('data', c => { b += c; });
    req.on('end', () => {
      calls.push(JSON.parse(b).method);
      if (reset) { reset = false; return req.socket.destroy(); }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ jsonrpc: '2.0', id: 1, result: [{ signature: 's' }] }));
    });
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  const p = new Pool([up('a', `http://127.0.0.1:${srv.address().port}`)]);
  assert.equal((await p.call('getSignaturesForAddress', ['x'])).result.length, 1, 'recovers with a single upstream');
  assert.equal(calls.length, 2);
  await sleep(1100);
  reset = true;
  const sent = await p.call('sendTransaction', ['tx']);
  assert.ok(sent.error, 'the caller decides about a resend');
  assert.equal(calls.filter(m => m === 'sendTransaction').length, 1);
  srv.close();
});

test('sendTransaction is never shared between identical calls', async () => {
  const a = await fakeRpc(async () => { await sleep(20); return { result: 'sig' }; });
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([up('a', a.url)]), cache });
  await Promise.all([g.rpc('sendTransaction', ['t']), g.rpc('sendTransaction', ['t'])]);
  assert.equal(a.calls.length, 2);
  await Promise.all([g.rpc('getBalance', ['x']), g.rpc('getBalance', ['x'])]);
  assert.equal(a.calls.filter(m => m === 'getBalance').length, 1);
  cache.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('settled transactions are cached, fresh and missing ones are not', async () => {
  let blockTime = old();
  const a = await fakeRpc(m => ({ result: m.params[0] === 'gone' ? null : { slot: 1, blockTime, meta: {} } }));
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([up('a', a.url)]), cache });
  const cfg = { encoding: 'json', maxSupportedTransactionVersion: 1 };
  await g.rpc('getTransaction', ['s1', cfg]);
  assert.equal((await g.rpc('getTransaction', ['s1', cfg])).result.slot, 1);
  assert.equal(a.calls.length, 1);
  await g.rpc('getTransaction', ['s1', { ...cfg, encoding: 'base64' }]);
  assert.equal(a.calls.length, 2, 'another encoding is another entry');
  blockTime = Math.floor(Date.now() / 1000);
  await g.rpc('getTransaction', ['s2', cfg]); await g.rpc('getTransaction', ['s2', cfg]);
  assert.equal(a.calls.length, 4, 'a fresh tx could still fork out');
  await g.rpc('getTransaction', ['gone', cfg]); await g.rpc('getTransaction', ['gone', cfg]);
  assert.equal(a.calls.length, 6);
  cache.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

// 2,500 signatures, newest first, one per slot; every 5th failed.
function chain() {
  const all = Array.from({ length: 2500 }, (_, i) => { const n = 2499 - i; return { signature: `sig${n}`, slot: 1000 + n, blockTime: 1_000_000 + n, err: n % 5 === 0 ? { InstructionError: [] } : null, memo: null, confirmationStatus: 'finalized' }; });
  return m => {
    if (m.method === 'getSignaturesForAddress') {
      const o = m.params[1] || {};
      const from = o.before ? all.findIndex(r => r.signature === o.before) + 1 : 0;
      return { result: all.slice(from, from + (o.limit || 1000)) };
    }
    if (m.method === 'getTransaction') return { result: { slot: Number(m.params[0].slice(3)) + 1000, blockTime: 1_000_000, meta: { err: null } } };
    return { result: null };
  };
}

test('getTransactionsForAddress supports filtering: asc, filtered, paged, oldest first', async () => {
  const a = await fakeRpc(chain());
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([up('a', a.url)]), cache });
  const out = [];
  let paginationToken;
  do {
    const { result } = await g.rpc('getTransactionsForAddress', ['A', { transactionDetails: 'full', sortOrder: 'asc', limit: 100, maxSupportedTransactionVersion: 1, encoding: 'json', filters: { status: 'succeeded', blockTime: { gte: 1_000_100, lt: 1_000_400 } }, ...(paginationToken ? { paginationToken } : {}) }]);
    out.push(...result.data);
    paginationToken = result.paginationToken;
  } while (paginationToken);
  assert.equal(out.length, 240, '300 in the window less the 60 failed');
  assert.ok(out.every((t, i) => !i || t.slot > out[i - 1].slot), 'ascending');
  assert.equal(out[0].slot, 1101, 'sig100 failed, so sig101 opens the window');
  cache.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('getTransactionsForAddress desc pages without gaps or repeats', async () => {
  const a = await fakeRpc(chain());
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([up('a', a.url)]), cache });
  const seen = [];
  let paginationToken;
  do {
    const { result } = await g.rpc('getTransactionsForAddress', ['A', { limit: 700, ...(paginationToken ? { paginationToken } : {}) }]);
    seen.push(...result.data.map(r => r.signature));
    paginationToken = result.paginationToken;
  } while (paginationToken);
  assert.equal(seen.length, 2500);
  assert.equal(new Set(seen).size, 2500);
  cache.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('getPriorityFeeEstimate returns levels and a single estimate', async () => {
  const a = await fakeRpc(() => ({ result: [10, 20, 30, 40, 50, 60, 70, 80, 90, 100].map(p => ({ slot: 1, prioritizationFee: p })) }));
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([up('a', a.url)]), cache });
  assert.equal((await g.rpc('getPriorityFeeEstimate', [{ options: { priorityLevel: 'High' } }])).result.priorityFeeEstimate, 80);
  const { priorityFeeLevels: l } = (await g.rpc('getPriorityFeeEstimate', [{ options: { includeAllPriorityFeeLevels: true } }])).result;
  assert.deepEqual([l.min, l.medium, l.unsafeMax], [10, 60, 100]);
  cache.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a mint with zero recent fees falls back to the hot pump account, not to a zero estimate', async () => {
  const a = await fakeRpc(m => ({ result: m.params[0]?.[0] === 'MINT' ? [{ slot: 1, prioritizationFee: 0 }] : [{ slot: 1, prioritizationFee: 1005 }] }));
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([up('a', a.url)]), cache });
  assert.equal((await g.rpc('getPriorityFeeEstimate', [{ accountKeys: ['MINT'] }])).result.priorityFeeEstimate, 1005);
  cache.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a full page outlasts an upstream slower than the normal wait', async () => {
  let busy = 0;
  const a = await fakeRpc(async m => {
    if (m.method === 'getSignaturesForAddress') return { result: Array.from({ length: 30 }, (_, i) => ({ signature: `s${i}`, slot: i, blockTime: 1, err: null })) };
    if (busy++ < 3) return { status: 429, body: { error: { code: 429, message: 'Too many requests' } } };
    return { result: { slot: 1, blockTime: 1, meta: {} } };
  });
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const pool = new Pool([up('a', a.url)], { maxWaitMs: 10 });
  const g = new Gateway({ pool, cache });
  const cool = pool.upstreams[0].coolUntil, set = cool.set.bind(cool);
  cool.set = (k) => set(k, Date.now() + 60);   // a 60 ms cooldown: longer than maxWaitMs, shorter than the test
  const { result, error } = await g.rpc('getTransactionsForAddress', ['A', { transactionDetails: 'full', limit: 30 }]);
  assert.equal(error, undefined);
  assert.equal(result.data.length, 30);
  cache.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('running out of wait reads as a rate limit, so client retry logic fires', async () => {
  const a = await fakeRpc(() => ({ status: 429, body: { error: { code: 429, message: 'Too many requests' } } }));
  const p = new Pool([up('a', a.url)], { maxWaitMs: 30 });
  await assert.rejects(p.call('getSlot', []), e => /rate|timeout|busy/i.test(e.message));
  a.close();
});

test('DAS methods fail clearly instead of pretending', async () => {
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([]), cache });
  assert.match((await g.rpc('getAsset', [{ id: 'x' }])).error.message, /DAS/);
  cache.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('only local pages and extensions may call', () => {
  const h = 'localhost:8899';
  assert.equal(allowed({ host: h }), true);
  assert.equal(allowed({ host: h, origin: 'http://localhost:3000' }), true);
  assert.equal(allowed({ host: h, origin: 'chrome-extension://abcdefghijklmnopabcdefghijklmnop' }), true);
  assert.equal(allowed({ host: h, origin: 'https://evil.example' }), false);
  assert.equal(allowed({ host: h, origin: 'http://localhost.evil.example' }), false);
  assert.equal(allowed({ host: 'evil.example' }), false);
});

test('tunnel callers need the token, and spoofed local Hosts through the tunnel do not skip it', () => {
  const t = { host: 'rpc.example.com', token: 'a'.repeat(43) }, good = `/t/${t.token}`;
  assert.equal(gate({ host: t.host }, good, t), 'tunnel');
  assert.equal(gate({ host: t.host }, '/', t), null);
  assert.equal(gate({ host: t.host }, '/status', t), null);
  assert.equal(gate({ host: t.host }, `/t/${'b'.repeat(43)}`, t), null);
  assert.equal(gate({ host: t.host }, '/t/aaa', t), null, 'a short token fails, and does not throw');
  assert.equal(gate({ host: '127.0.0.1:8899', 'cf-ray': 'x' }, '/status', t), null, 'via Cloudflare, even with a local Host');
  assert.equal(gate({ host: '127.0.0.1:8899', 'cf-connecting-ip': '1.2.3.4' }, '/', t), null);
  assert.equal(gate({ host: t.host, origin: 'https://evil.example' }, good, t), null, 'no browsers on the tunnel');
  assert.equal(gate({ host: '127.0.0.1:8899', 'cf-ray': 'x' }, good, null), null, 'no tunnel set up, nothing remote gets in');
  assert.equal(gate({ host: '127.0.0.1:8899' }, '/', t), 'local');
});

test('over HTTP, a remote caller gets RPC with the token and nothing without it', async () => {
  const a = await fakeRpc(() => ({ result: 42 }));
  const dir = tmp(), token = 'c'.repeat(43);
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: 'rpc.example.com', token }));
  const s = await start({ port: 0, upstreams: [up('a', a.url)], wsUrl: 'ws://127.0.0.1:9', dataDir: dir });
  const call = (path, method = 'POST') => new Promise(resolve => {
    const req = http.request({ host: '127.0.0.1', port: s.port, path, method, headers: { host: 'rpc.example.com', 'cf-ray': 'x', 'content-type': 'application/json' } }, res => {
      let b = ''; res.on('data', c => { b += c; }); res.on('end', () => resolve({ status: res.statusCode, body: b }));
    });
    if (method === 'POST') req.write(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getSlot' }));
    req.end();
  });
  assert.equal(JSON.parse((await call(`/t/${token}`)).body).result, 42);
  assert.equal((await call('/')).status, 403);
  assert.equal((await call('/status', 'GET')).status, 403);
  assert.equal((await call(`/t/${token}`, 'GET')).status, 405);
  await s.stop(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

// A fake chain with a socket we can cut, to prove the repair path end to end.
async function fakeChain() {
  const txs = [];
  const rpc = await fakeRpc(m => {
    if (m.method === 'getSignaturesForAddress') {
      const until = m.params[1]?.until, rows = [...txs].reverse(), end = until ? rows.findIndex(r => r.signature === until) : rows.length;
      return { result: rows.slice(0, end < 0 ? rows.length : end) };
    }
    if (m.method === 'getTransaction') { const t = txs.find(x => x.signature === m.params[0]); return { result: t ? { slot: t.slot, blockTime: t.blockTime, meta: { err: t.err, logMessages: [`log ${t.signature}`] }, transaction: 'b64' } : null }; }
    return { result: null };
  });
  const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise(r => wss.once('listening', r));
  let subId = 100, live = [];
  wss.on('connection', ws => {
    ws.on('message', raw => {
      const m = JSON.parse(raw);
      if (/Subscribe$/.test(m.method) && !/Unsub/.test(m.method)) { const id = subId++; live.push({ ws, id }); ws.send(JSON.stringify({ jsonrpc: '2.0', id: m.id, result: id })); } else ws.send(JSON.stringify({ jsonrpc: '2.0', id: m.id, result: true }));
    });
  });
  const add = (signature, { stream = true, err = null } = {}) => {
    const t = { signature, slot: txs.length + 1, blockTime: Math.floor(Date.now() / 1000) - 3600, err };
    txs.push(t);
    if (stream) for (const { ws, id } of live) if (ws.readyState === 1) ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'logsNotification', params: { subscription: id, result: { context: { slot: t.slot }, value: { signature, err, logs: [] } } } }));
  };
  return { rpc, add, url: `ws://127.0.0.1:${wss.address().port}`, cut: () => { live = []; for (const c of wss.clients) c.terminate(); }, sockets: () => wss.clients.size, close: () => { wss.close(); rpc.close(); } };
}
function connect(port) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}`), got = [], acks = new Map();
  ws.onmessage = e => { const m = JSON.parse(e.data); if (m.id != null) acks.get(m.id)?.(m); else got.push(m); };
  const send = (id, method, params) => new Promise(r => { acks.set(id, r); ws.send(JSON.stringify({ jsonrpc: '2.0', id, method, params })); });
  return new Promise(r => { ws.onopen = () => r({ ws, got, send }); });
}

test('two clients share one subscription, and a cut socket loses nothing', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port), b = await connect(s.port);
  const sub = { mentions: ['COIN'] }, opt = { commitment: 'confirmed' };
  c.add('before-subscribing');
  await a.send(1, 'logsSubscribe', [sub, opt]);
  await b.send(1, 'logsSubscribe', [sub, opt]);
  assert.equal(s.hub.subs.size, 1);
  await until(() => [...s.hub.subs.values()][0].baselined);
  c.add('t1');
  await until(() => a.got.length === 1 && b.got.length === 1);
  assert.equal(a.got[0].params.result.value.signature, 't1');
  assert.notEqual(a.got[0].params.subscription, b.got[0].params.subscription);
  c.cut();
  c.add('gap1', { stream: false }); c.add('gap-failed', { stream: false, err: { x: 1 } }); c.add('gap2', { stream: false });
  await until(() => a.got.length === 3);
  const sigs = a.got.map(m => m.params.result.value.signature);
  assert.deepEqual(sigs, ['t1', 'gap1', 'gap2'], 'repaired in order, failed skipped, none before the subscription');
  assert.deepEqual(a.got[1].params.result.value.logs, ['log gap1']);
  c.add('t2');
  await until(() => a.got.length === 4);
  assert.equal(a.got[3].params.result.value.signature, 't2');
  a.ws.close(); b.ws.close();
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a sweep fills a transaction the live socket silently skipped, once', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  c.add('t0');
  await until(() => a.got.length === 1);
  c.add('t1'); c.add('skipped', { stream: false }); c.add('t3');
  await until(() => a.got.length === 3);
  await s.hub.repair(sub);
  await s.hub.repair(sub);
  assert.deepEqual(a.got.map(m => m.params.result.value.signature).sort(), ['skipped', 't0', 't1', 't3']);
  assert.equal(s.hub.recovered, 1);
  a.ws.close();
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a transaction that reaches history before the socket is still delivered live', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port);
  c.add('old');
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  c.add('race', { stream: false });
  await s.hub.repair(sub);
  await until(() => a.got.length === 1);
  assert.deepEqual(a.got.map(m => m.params.result.value.signature), ['race'], 'history got there first, sent once');
  s.hub.deliver(sub, { context: { slot: 9 }, value: { signature: 'race', err: null, logs: [] } });
  await sleep(50);
  assert.equal(a.got.length, 1, 'the late socket copy is not a second trade');
  s.hub.deliver(sub, { context: { slot: 9 }, value: { signature: 'live', err: null, logs: [] } });
  await until(() => a.got.length === 2);
  assert.equal(a.got[1].params.result.value.signature, 'live');
  a.ws.close();
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a socket cut in the first seconds, before any sweep, is still repaired', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['FRESHCOIN'] }, {}]);
  await until(() => [...s.hub.subs.values()][0].baselined);
  c.cut();
  c.add('first-buy', { stream: false });
  await until(() => a.got.length === 1);
  assert.equal(a.got[0]?.params.result.value.signature, 'first-buy', 'a coin with no history at subscribe time keeps its first trade');
  a.ws.close();
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a repair that fails midway keeps its checkpoint, so the next sweep finds the row', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  c.add('lost', { stream: false });
  const real = s.gateway.transaction;
  s.gateway.transaction = () => { throw new Error('rate limited'); };
  await s.hub.repair(sub);
  s.gateway.transaction = real;
  await s.hub.repair(sub);
  await until(() => a.got.length === 1);
  assert.equal(a.got[0]?.params.result.value.signature, 'lost');
  a.ws.close();
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a failed baseline retries by itself instead of waiting for the sweep', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const real = s.gateway.signatures.bind(s.gateway);
  let fails = 1;
  s.gateway.signatures = (...a) => { if (fails-- > 0) throw new Error('reset'); return real(...a); };
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  assert.equal(await until(() => sub.baselined, 4000), true);
  assert.match(s.hub.status().lastRepairError, /baseline: reset/);
  a.ws.close();
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('transactionSubscribe delivers Helius-shaped notifications and skips failed by default', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000 } });
  const a = await connect(s.port);
  const ack = await a.send(1, 'transactionSubscribe', [{ accountInclude: ['W1', 'W2'], failed: false }, { encoding: 'base64', maxSupportedTransactionVersion: 1 }]);
  assert.equal(typeof ack.result, 'number');
  c.add('bad', { err: { x: 1 } });
  c.add('good');
  await until(() => a.got.length >= 1);
  await sleep(50);
  assert.equal(a.got.length, 1, 'seen on both addresses, delivered once');
  const n = a.got[0];
  assert.equal(n.method, 'transactionNotification');
  assert.equal(n.params.subscription, ack.result);
  assert.equal(n.params.result.signature, 'good');
  assert.equal(n.params.result.transaction.transaction, 'b64');
  a.ws.close();
  await sleep(30);
  assert.equal(s.hub.subs.size, 0, 'closing the client frees its upstream subscriptions');
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
