import test from 'node:test';
import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { base58 } from '../src/holders.mjs';
import { Gateway } from '../src/gateway.mjs';
import { Pool, BusyError, TooLargeError } from '../src/pool.mjs';
import { start } from '../src/server.mjs';
import { fakeRpc, up, tmp } from './helpers.mjs';
import { validateConfig } from '../src/upstreams.mjs';

const keys = Array.from({ length: 101 }, (_, i) => base58(Buffer.alloc(32, i)));
const cfg = { encoding: 'base64' };
const account = k => k === keys[1] ? null : { data: [Buffer.from(k).toString('base64'), 'base64'] };
const result = k => ({ context: { slot: 88 }, value: Array.isArray(k) ? k.map(account) : account(k) });
const pair = (g, opts) => Promise.all(keys.slice(0, 2).map(k => g.rpc('getAccountInfo', [k, cfg], opts)));

test('local batch preserves ids, context and nulls, splits options and bypasses invalid calls', async t => {
  assert.throws(() => validateConfig({ combineAccounts: 1 }));
  const fake = await fakeRpc(({ params: [k] }) => ({ result: result(k) }));
  t.after(() => fake.close());
  const dataDir = tmp();
  writeFileSync(join(dataDir, 'upstreams.json'), JSON.stringify({ combineAccounts: true }));
  const s = await start({ port: 0, dataDir, upstreams: [up('fake', fake.url)] });
  t.after(() => s.stop());
  const options = [cfg, { ...cfg, commitment: 'confirmed' }, { ...cfg, commitment: 'finalized' },
    { ...cfg, dataSlice: { offset: 0, length: 2 } }, { ...cfg, minContextSlot: 70 }];
  const params = options.flatMap(o => [keys[0], keys[1], keys[0]].map(k => [k, o]));
  params.push(['1'.repeat(33), cfg], [keys[0], { ...cfg, extra: true }], [keys[0], { encoding: 'jsonParsed' }], [keys[1], { ...cfg, dataSlice: null }]);
  const body = params.map((params, i) => ({ method: 'getAccountInfo', id: i % 2 ? i : 'id' + i, params }));
  const response = await fetch('http://127.0.0.1:' + s.port, { method: 'POST', body: JSON.stringify(body) });
  assert.deepEqual(await response.json(), body.map(({ id, params }) => ({ jsonrpc: '2.0', id, result: result(params[0]) })));
  assert.equal(fake.calls.filter(m => m === 'getMultipleAccounts').length, 5);
  assert.equal(fake.calls.length, 9);
  assert.deepEqual(fake.bodies.filter(b => b.method === 'getMultipleAccounts').map(b => b.params[1]), options);
});

test('101 distinct keys split at 100, with separate deadlines and priorities', async () => {
  const calls = [];
  const g = new Gateway({ combineAccounts: true, pool: { async call(m, [k]) { calls.push(k); return { result: result(k) }; } } });
  const replies = await Promise.all([...keys.map(k => g.rpc('getAccountInfo', [k, cfg])),
    pair(g, { maxWaitMs: 3 }), pair(g, { priority: 'background' })]);
  assert.deepEqual(replies.slice(0, 101).map(r => r.result.value), keys.map(account));
  assert.deepEqual(calls.map(k => Array.isArray(k) ? k.length : 1).sort((a,b) => a-b), [1,2,2,100]);
  g.stop();
});

test('bad id, short array, error, timeout, oversized body and 429 cannot fan out to singles', async () => {
  for (const bad of [
    { status: 200, body: { jsonrpc: '2.0', id: 2, result: result(keys.slice(0, 2)) } },
    { status: 200, body: { jsonrpc: '2.0', id: 1, result: result([keys[0]]) } },
    { status: 200, body: { jsonrpc: '2.0', id: 1, error: { code: -32602, message: 'invalid' } } },
    new DOMException('timeout', 'TimeoutError'), new TooLargeError('fake', 'getMultipleAccounts', 1), { status: 429 },
  ]) {
    const pool = new Pool([up('fake', 'unused')]), g = new Gateway({ combineAccounts: true, pool });
    const calls = [];
    pool.upstreams[0].post = async (m, p, o) => {
      calls.push(m);
      assert.equal(o.maxBytes, 16 * 2 ** 20);
      if (bad instanceof Error) throw bad;
      return bad;
    };
    const out = await pair(g);
    assert(out.every(r => r.error && !r.result));
    assert.deepEqual(calls, ['getMultipleAccounts']);
    if (bad.status === 429) {
      assert.equal(pool.room('getMultipleAccounts'), false);
      assert(out.every(r => r.error.code === -32429));
    }
    g.stop();
  }
  const g = new Gateway({ combineAccounts: true, pool: { async call() { throw new BusyError('getMultipleAccounts'); } } });
  await assert.rejects(pair(g), BusyError);
  g.stop();
});

test('single-only sources, tunnel calls and configured fallback do not enter a group', async t => {
  const fake = await fakeRpc(({ params: [k] }) => ({ result: result(k) }));
  t.after(() => fake.close());
  const single = { ...up('single', fake.url), only: ['getAccountInfo'] };
  const g = new Gateway({ pool: new Pool([single]), combineAccounts: true });
  t.after(() => g.stop());
  assert.deepEqual((await pair(g)).map(r => r.result), keys.slice(0,2).map(result));
  const body = keys.slice(0,2).map((k, id) => ({ id, method: 'getAccountInfo', params: [k, cfg] }));
  for (const local of [false, true]) {
    const dataDir = tmp();
    writeFileSync(join(dataDir, 'tunnel.json'), JSON.stringify({ token: 'mock' }));
    writeFileSync(join(dataDir, 'upstreams.json'), JSON.stringify({ combineAccounts: true,
      ...(local ? { fallback: { url: fake.url } } : {}) }));
    const s = await start({ dataDir, port: 0, upstreams: [up('mock', fake.url)] });
    try {
      const r = await fetch('http://127.0.0.1:' + s.port + (local ? '/' : '/t/mock'), {
        method: 'POST', headers: local ? {} : { 'cf-ray': 'test' }, body: JSON.stringify(body),
      });
      assert.equal(r.status, 200);
      assert.deepEqual((await r.json()).map(x => x.result), keys.slice(0,2).map(result));
      assert.equal(s.gateway.accounts.stats.eligible, 0);
    } finally { await s.stop(); }
  }
  assert.deepEqual(fake.calls, Array(6).fill('getAccountInfo'));
});
