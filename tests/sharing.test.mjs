import test from 'node:test';
import assert from 'node:assert/strict';
import { Gateway } from '../src/gateway.mjs';
import { TxCache } from '../src/cache.mjs';
import { Pool, BusyError } from '../src/pool.mjs';
import { TRACK_CFG } from '../src/tracker.mjs';

const site = { commitment: 'confirmed', maxSupportedTransactionVersion: 1 };
const body = { version: 0, blockTime: 1, meta: { err: null } };

function fixture(t, pool) {
  const cache = new TxCache(':memory:'), g = new Gateway({ pool, cache });
  t.after(() => { g.stop(); cache.close(); pool.stop?.(); });
  return g;
}

test('site, repair and tracker share one cold lookup and write, then one warm lookup', async t => {
  const calls = [];
  const g = fixture(t, { call: async (m, params) => { calls.push(params); return { result: body }; } });
  const burst = () => Promise.all([g.transaction(['sig', TRACK_CFG]), g.rpc('getTransaction', ['sig', site]),
    g.transaction(['sig', { ...site, encoding: 'json' }], { priority: 'live' })]);
  for (const r of [...await burst(), ...await burst()]) assert.deepEqual(r.result, body);
  assert.deepEqual(calls, [['sig', TRACK_CFG]]);
  assert.deepEqual([g.cache.misses, g.cache.puts, g.cache.hits, g.sharing.joined], [1, 1, 1, 4]);
});

test('distinct commitments, versions, encodings, extra fields and positional arguments stay separate', async t => {
  let calls = 0;
  const g = fixture(t, { call: async () => { calls++; return { result: null }; } });
  const configs = [site, { ...site, commitment: 'finalized' }, { ...site, maxSupportedTransactionVersion: 0 },
    { ...site, encoding: 'base64' }, { ...site, extra: 1 }, { ...site, encoding: null }];
  await Promise.all([...configs.map(cfg => g.transaction(['s', cfg])), g.transaction(['s', site, 1])]);
  assert.equal(calls, 7);
  assert.equal(g.cache.puts, 0);
});

test('a site promotes a queued tracker read without changing the next background request', async t => {
  const pool = new Pool([{ name: 'fixture', rps: 1, methodRps: 1, burst: 3, history: true }], { now: () => 1 });
  const g = fixture(t, pool), u = pool.upstreams[0];
  let sends = 0;
  u.send = async () => { sends++; return { status: 200, body: { result: body } }; };
  u.bucket('getTransaction').spend();
  const bg = Object.freeze({ priority: 'background', maxWaitMs: 2000 });
  const a = g.transaction(['s', TRACK_CFG], bg);
  assert.equal(pool.waiting, 1);
  const b = g.transaction(['s', site], { maxWaitMs: 0 });
  assert.deepEqual(await a, await b);
  assert.equal(sends, 1);
  assert.equal(g.sharing.promoted, 1);
  assert.equal(pool.waiting, 0);
  await assert.rejects(g.transaction(['another', TRACK_CFG], { ...bg, maxWaitMs: 0 }), BusyError);
});

test('a longer waiter can retry a shared busy miss and errors never stick', async t => {
  let n = 0;
  const g = fixture(t, { call: async () => {
    if (++n === 1) throw new BusyError('getTransaction');
    return n === 2 ? { error: { code: -32000 } } : { result: body };
  } });
  const short = g.transaction(['s', site], { maxWaitMs: 0 });
  const long = g.transaction(['s', TRACK_CFG], { maxWaitMs: 100 });
  await assert.rejects(short, BusyError);
  assert.equal((await long).error.code, -32000);
  assert.deepEqual((await g.transaction(['s', site])).result, body);
  assert.equal(g.cache.puts, 1);
});
