// Item 5: sendTransaction goes to every upstream that takes sends.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { rmSync } from 'node:fs';
import { join } from 'node:path';
import { Pool, BusyError } from '../src/pool.mjs';
import { TxCache } from '../src/cache.mjs';
import { Gateway } from '../src/gateway.mjs';
import { fakeRpc, up, tmp, sleep } from './helpers.mjs';

test('a send goes to every upstream once, in parallel, and the first result wins', async () => {
  const slow = await fakeRpc(async () => { await sleep(300); return { result: 'sig' }; });
  const fast = await fakeRpc(async () => { await sleep(20); return { result: 'sig' }; });
  const p = new Pool([up('slow', slow.url), up('fast', fast.url)]);
  const t = Date.now();
  assert.deepEqual(await p.broadcast('sendTransaction', ['tx']), { result: 'sig' });
  assert.ok(Date.now() - t < 250, 'did not wait for the slow one');
  await sleep(350);
  assert.equal(slow.calls.length, 1);
  assert.equal(fast.calls.length, 1);
  slow.close(); fast.close();
});

test('one failing upstream does not fail the send', async () => {
  const bad = await fakeRpc(() => ({ status: 502, body: '<html>' }));
  const good = await fakeRpc(async () => { await sleep(50); return { result: 'sig' }; });
  const p = new Pool([up('bad', bad.url), up('good', good.url)]);
  assert.deepEqual(await p.broadcast('sendTransaction', ['tx']), { result: 'sig' });
  assert.equal(bad.calls.length, 1, 'tried once, no retry');
  bad.close(); good.close();
});

test('when all fail, a real RPC error is returned ahead of a network error', async () => {
  const srv = http.createServer((req, res) => req.socket.destroy());
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  const rpcErr = await fakeRpc(async () => { await sleep(50); return { error: { code: -32002, message: 'Transaction simulation failed: Blockhash not found' } }; });
  const p = new Pool([up('rpc', rpcErr.url), up('down', `http://127.0.0.1:${srv.address().port}`)]);
  const out = await p.broadcast('sendTransaction', ['tx']);
  assert.equal(out.error.code, -32002);
  assert.equal(rpcErr.calls.length, 1);
  srv.close(); rpcErr.close();
});

test('only network errors: a network error comes back, not a throw', async () => {
  const srv = http.createServer((req, res) => req.socket.destroy());
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  const p = new Pool([up('down', `http://127.0.0.1:${srv.address().port}`)]);
  const out = await p.broadcast('sendTransaction', ['tx']);
  assert.match(out.error.message, /down unreachable/);
  srv.close();
});

test('an upstream that refuses sends is skipped next time; all busy throws BusyError', async () => {
  const refuses = await fakeRpc(() => ({ status: 403, body: { error: { code: -32000, message: 'paid plan' } } }));
  const ok = await fakeRpc(() => ({ result: 'sig' }));
  const p = new Pool([up('refuses', refuses.url), up('ok', ok.url)]);
  await p.broadcast('sendTransaction', ['tx']);
  await p.broadcast('sendTransaction', ['tx']);
  assert.equal(refuses.calls.length, 1);
  assert.equal(ok.calls.length, 2);
  for (const u of p.upstreams) u.coolUntil.set('*', Date.now() + 60_000);
  await assert.rejects(p.broadcast('sendTransaction', ['tx'], { maxWaitMs: 30 }), BusyError);
  refuses.close(); ok.close();
});

test('the gateway broadcasts sendTransaction and nothing else', async () => {
  const a = await fakeRpc(() => ({ result: 'sig' })), b = await fakeRpc(() => ({ result: 'sig' }));
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  const g = new Gateway({ pool: new Pool([up('a', a.url), up('b', b.url)]), cache });
  assert.deepEqual(await g.rpc('sendTransaction', ['tx']), { result: 'sig' });
  await sleep(50);
  assert.equal(a.calls.length + b.calls.length, 2);
  await g.rpc('simulateTransaction', ['tx']);
  assert.equal(a.calls.length + b.calls.length, 3);
  cache.close(); a.close(); b.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

// Review 2, R6.
test('a failed send is not held up by a cooling upstream', async () => {
  const a = await fakeRpc(() => ({ error: { code: -32002, message: 'Transaction simulation failed', data: { err: 'BlockhashNotFound' } } }));
  const b = await fakeRpc(() => ({ status: 429, body: { error: { code: 429, message: 'Too many requests' } } }));
  const p = new Pool([up('a', a.url), up('b', b.url)]);
  await p.broadcast('sendTransaction', ['tx']);   // b now cools for 10 s
  const t = Date.now(), out = await p.broadcast('sendTransaction', ['tx']);
  assert.equal(out.error.code, -32002);
  assert.ok(Date.now() - t < 1800, `answered in ${Date.now() - t} ms`);
  assert.equal(b.calls.length, 1, 'the cooling upstream is skipped, not retried');
  a.close(); b.close();
});

test('once a real RPC error is in, a slow upstream gets 2 s more', async () => {
  const a = await fakeRpc(() => ({ error: { code: -32002, message: 'Blockhash not found' } }));
  const slow = await fakeRpc(async () => { await sleep(5000); return { result: 'sig' }; });
  const p = new Pool([up('a', a.url), up('slow', slow.url)]);
  const t = Date.now(), out = await p.broadcast('sendTransaction', ['tx']);
  const took = Date.now() - t;
  assert.equal(out.error.code, -32002);
  assert.ok(took >= 1900 && took < 3000, `returned after ${took} ms`);
  a.close(); slow.close();
});

test('a result inside the grace still wins over the RPC error', async () => {
  const a = await fakeRpc(() => ({ error: { code: -32002, message: 'Blockhash not found' } }));
  const b = await fakeRpc(async () => { await sleep(500); return { result: 'sig' }; });
  const p = new Pool([up('a', a.url), up('b', b.url)]);
  assert.deepEqual(await p.broadcast('sendTransaction', ['tx']), { result: 'sig' });
  a.close(); b.close();
});

test('network failures in a row double an upstream\'s cooldown up to 15 s, and any HTTP answer resets it', async () => {
  const p = new Pool([up('a', 'http://127.0.0.1:9')]), u = p.upstreams[0];
  const cool = () => Math.round((u.coolUntil.get('*') - Date.now()) / 1000);
  const seen = [];
  for (let i = 0; i < 6; i++) { u.netDown(); seen.push(cool()); }
  assert.deepEqual(seen, [1, 2, 4, 8, 15, 15]);
  u.answered();
  u.netDown();
  assert.equal(cool(), 1);
});

test('call backs off an unreachable upstream', async () => {
  const live = await fakeRpc(() => ({ result: 'ok' }));
  const p = new Pool([up('dead', 'http://127.0.0.1:9'), up('live', live.url)]);
  p.upstreams[1].lastUsed = Date.now() + 1e9;   // dead goes first while it is a candidate
  assert.equal((await p.call('getSlot', [])).result, 'ok');
  assert.equal(p.upstreams[0].netFails, 1);
  live.close();
});

test('broadcast backs off an unreachable upstream', async () => {
  const p = new Pool([up('dead', 'http://127.0.0.1:9')]), u = p.upstreams[0];
  assert.match((await p.broadcast('sendTransaction', ['tx'])).error.message, /dead unreachable/);
  assert.equal(u.netFails, 1);
  u.coolUntil.clear();
  await p.broadcast('sendTransaction', ['tx']);
  assert.equal(u.netFails, 2);
  assert.ok(u.coolUntil.get('*') - Date.now() > 1500, 'cools for 2 s after the second failure in a row');
});
