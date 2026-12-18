import test from 'node:test';
import assert from 'node:assert/strict';
import { TxCache } from '../src/cache.mjs';

function fixture(t, opts) {
  const cache = new TxCache(':memory:', opts);
  t.after(() => cache.close());
  return cache;
}
const cfg = { maxSupportedTransactionVersion: 1 }, tx = { blockTime: 1, version: 0, meta: { logMessages: ['ok'] } };

test('settled hot hits obey version and encoding rules, and isolate mutable response fields', t => {
  const c = fixture(t);
  c.store('s', cfg, tx);
  assert.equal(c.lookup('s'), null);
  assert.equal(c.lookup('s', { ...cfg, encoding: 'base64' }), null);
  assert.equal(c.status().hotHits, 0);
  const a = c.lookup('s', cfg);
  a.meta.logMessages[0] = 'changed';
  assert.deepEqual(c.peek('s', cfg), tx);
  assert.deepEqual(c.lookup('s', { maxSupportedTransactionVersion: 0 }), tx);
  assert.equal(c.status().hotHits, 2);
  c.writeDisk('s|json', { ...tx, version: 'legacy' });
  assert.equal('version' in c.lookup('s'), false);
});

test('young transactions do not populate settled memory until finalized', t => {
  let now = 1000;
  const c = fixture(t, { now: () => now });
  c.store('s', cfg, tx);
  assert.equal(c.status().hotBytes, 0);
  assert.equal(c.lookup('s', cfg), null);
  assert.deepEqual(c.lookup('s', { ...cfg, commitment: 'confirmed' }), tx);
  now += 31000;
  c.settle(new Map([['s', { confirmationStatus: 'finalized' }]]));
  assert.deepEqual(c.lookup('s', cfg), tx);
  assert.equal(c.status().hotHits, 1);
});

test('eviction keeps recent reads, disk refills the cache, and a trim invalidates it', t => {
  const c = fixture(t, { maxBytes: 1 });
  for (let i = 0; i < 512; i++) c.store('s' + i, cfg, tx);
  c.lookup('s0', cfg);
  c.store('new', cfg, tx);
  assert.equal(c.hot.size, 512);
  assert.ok(c.hot.has('s0|json'));
  assert.equal(c.hot.has('s1|json'), false);
  assert.deepEqual(c.lookup('s1', cfg), tx);
  assert.ok(c.hot.has('s1|json'));
  assert.equal(c.hotHits, 1);
  c.trim();
  assert.equal(c.hot.size, 0);
  assert.equal(c.status().hotBytes, 0);
});

test('the byte budget handles multibyte JSON and oversized replacements', t => {
  const c = fixture(t);
  const json = '界'.repeat(1500000);
  c.remember('a', json);
  c.remember('b', json);
  assert.equal(c.hot.size, 1);
  assert.equal(c.status().hotBytes, 4500001);
  c.remember('b', json + json);
  assert.equal(c.status().hotBytes, 0);
});
