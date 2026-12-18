// Upgrades item 2a: a client's `until` is cut here, never sent upstream.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { join } from 'node:path';
import { Pool } from '../src/pool.mjs';
import { TxCache } from '../src/cache.mjs';
import { Gateway } from '../src/gateway.mjs';
import { fakeChain, up, tmp, sleep } from './helpers.mjs';

async function boot(n = 30, delayMs = 0) {
  const c = await fakeChain(), dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'));
  for (let i = 1; i <= n; i++) c.add(`r${i}`, { stream: false });   // newest is r30
  const g = new Gateway({ pool: new Pool([up('a', c.rpc.url)]), cache });
  if (delayMs) { const real = g.pool.call.bind(g.pool); g.pool.call = async (...a) => { await sleep(delayMs); return real(...a); }; }
  const sigs = async (...params) => (await g.rpc('getSignaturesForAddress', params)).result.map(r => r.signature);
  const history = () => c.rpc.bodies.filter(b => b.method === 'getSignaturesForAddress').map(b => b.params);
  return { c, g, sigs, history, done: () => { cache.close(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const range = (hi, lo) => Array.from({ length: hi - lo + 1 }, (_, i) => `r${hi - i}`);

test('until is cut locally: the same rows as an upstream cut, and the upstream never sees it', async () => {
  const { sigs, history, done } = await boot();
  assert.deepEqual(await sigs('COIN', { until: 'r25', limit: 100 }), range(30, 26), 'stops before until');
  assert.deepEqual(await sigs('COIN', { limit: 100 }), range(30, 1), 'without until');
  assert.deepEqual(await sigs('COIN', { before: 'r20', until: 'r15', limit: 100 }), range(19, 16), 'with before');
  assert.deepEqual(await sigs('COIN', { before: 'r20', until: 'r2', limit: 5 }), range(19, 15), 'until not in the page: the page as is');
  assert.deepEqual(await sigs('COIN', { until: 'r30', limit: 100 }), [], 'until as the first row');
  assert.deepEqual(await sigs('COIN', { until: 'gone', limit: 10 }), range(30, 21), 'until never seen');
  assert.deepEqual(await sigs('COIN'), range(30, 1), 'no options object');
  assert.deepEqual(await sigs('COIN', { until: null, limit: 3 }), range(30, 28));
  assert.equal(history().some(p => p[1] && 'until' in p[1]), false, 'upstream never sees until');
  assert.deepEqual(history()[2], ['COIN', { before: 'r20', limit: 100 }], 'the other options pass through in order');
  done();
});

test('calls that differ only in until share one upstream request', async () => {
  const { sigs, history, done } = await boot(30, 100);
  const out = await Promise.all([sigs('COIN', { until: 'r28', limit: 100, commitment: 'confirmed' }), sigs('COIN', { until: 'r10', limit: 100, commitment: 'confirmed' }), sigs('COIN', { limit: 100, commitment: 'confirmed' })]);
  assert.deepEqual(out.map(x => x.length), [2, 20, 30]);
  assert.equal(history().length, 1);
  done();
});

test('an upstream error comes back as it is', async () => {
  const { c, g, done } = await boot(0);
  c.rpc.close();
  const res = await g.rpc('getSignaturesForAddress', ['COIN', { until: 'x', limit: 5 }]);
  assert.match(res.error.message, /unreachable/);
  done();
});
