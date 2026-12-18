// Upgrades item 2b: every body that passes through is kept, one per signature and encoding, served by version rules;
// young ones wait in memory until finalized.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { join } from 'node:path';
import { Pool } from '../src/pool.mjs';
import { TxCache } from '../src/cache.mjs';
import { Gateway } from '../src/gateway.mjs';
import { fakeRpc, up, tmp } from './helpers.mjs';

// txs: sig -> { version: 'legacy' | 0, blockTime }. statuses: sig -> a status entry or null.
async function boot(txs, { statuses = {}, clock = null } = {}) {
  const rpc = await fakeRpc(m => {
    if (m.method === 'getTransaction') {
      const [sig, cfg = {}] = m.params, t = txs[sig];
      if (!t) return { result: null };
      if (t.version !== 'legacy' && (cfg.maxSupportedTransactionVersion === undefined || t.version > cfg.maxSupportedTransactionVersion)) return { error: { code: -32015, message: `Transaction version (${t.version}) is not supported by the requesting client.` } };
      return { result: { slot: 9, blockTime: t.blockTime, meta: { err: null, logMessages: [sig] }, transaction: { signatures: [sig] }, ...(cfg.maxSupportedTransactionVersion !== undefined ? { version: t.version } : {}) } };
    }
    if (m.method === 'getSignatureStatuses') return { result: { context: { slot: 10 }, value: m.params[0].map(s => statuses[s] ?? null) } };
    return { result: null };
  });
  const dir = tmp(), cache = new TxCache(join(dir, 'c.sqlite'), clock ? { now: () => clock.t } : {});
  const g = new Gateway({ pool: new Pool([up('a', rpc.url)]), cache, settleMs: 3_600_000 });
  const get = (sig, cfg) => g.rpc('getTransaction', cfg === undefined ? [sig] : [sig, cfg]);
  const upstream = m => rpc.bodies.filter(b => b.method === m).length;
  return { rpc, cache, g, get, upstream, done: () => { g.stop(); cache.close(); rpc.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const OLD = Math.floor(Date.now() / 1000) - 3600;

test('version rules: a legacy body serves every request, a v0 body only those that allow it', async () => {
  const { get, upstream, done } = await boot({ L: { version: 'legacy', blockTime: OLD }, V: { version: 0, blockTime: OLD } });
  const plain = await get('L', { encoding: 'json' });
  assert.equal('version' in plain.result, false, 'asked without maxSupportedTransactionVersion: no version field');
  const withMax = await get('L', { encoding: 'json', maxSupportedTransactionVersion: 0 });
  assert.equal(withMax.result.version, 'legacy');
  const again = await get('L', { maxSupportedTransactionVersion: 1 });
  assert.equal(again.result.version, 'legacy');
  assert.equal('version' in (await get('L')).result, false);
  assert.equal(upstream('getTransaction'), 1, 'one fetch serves all four, json being the default encoding');

  assert.equal((await get('V', { maxSupportedTransactionVersion: 1 })).result.version, 0);
  assert.equal((await get('V', { maxSupportedTransactionVersion: 0 })).result.version, 0);
  assert.equal(upstream('getTransaction'), 2);
  const refused = await get('V', { encoding: 'json' });
  assert.equal(refused.error.code, -32015, 'a request that cannot take a v0 body goes upstream and gets its error');
  assert.equal(upstream('getTransaction'), 3);
  assert.equal((await get('V', { encoding: 'base64', maxSupportedTransactionVersion: 0 })).result.version, 0);
  assert.equal(upstream('getTransaction'), 4, 'another encoding is another body');
  done();
});

test('bodies written under the old key forms still hit', async () => {
  const { cache, get, upstream, done } = await boot({});
  const body = (sig, version) => ({ slot: 1, blockTime: OLD, meta: { err: null }, transaction: { signatures: [sig] }, ...(version === undefined ? {} : { version }) });
  cache.writeDisk('A|json|1', body('A', 0));
  cache.writeDisk('B|json|0', body('B', 'legacy'));
  cache.writeDisk('C|json|legacy', body('C'));
  cache.writeDisk('D|base64|legacy', body('D'));
  assert.equal((await get('A', { maxSupportedTransactionVersion: 1, commitment: 'confirmed' })).result.version, 0);
  assert.equal((await get('B', { maxSupportedTransactionVersion: 0 })).result.version, 'legacy');
  assert.equal((await get('C', { maxSupportedTransactionVersion: 1 })).result.version, 'legacy', 'a body stored for a legacy request is legacy');
  assert.equal('version' in (await get('C')).result, false);
  assert.equal('version' in (await get('D', 'base64')).result, false, 'the old string form of the config');
  assert.equal(upstream('getTransaction'), 0);
  assert.ok(cache.readDisk('A|json'), 'copied under the new key');
  done();
});

test('a young body is served to confirmed and processed, not to a default-commitment request', async () => {
  const now = Math.floor(Date.now() / 1000);
  const { cache, get, upstream, g, done } = await boot({ Y: { version: 0, blockTime: now } });
  const cfg = { maxSupportedTransactionVersion: 1, commitment: 'confirmed' };
  assert.ok((await get('Y', cfg)).result);
  assert.equal(cache.status().young, 1);
  assert.ok((await get('Y', cfg)).result);
  assert.ok((await get('Y', { ...cfg, commitment: 'processed' })).result);
  assert.equal(upstream('getTransaction'), 1);
  assert.ok((await get('Y', { maxSupportedTransactionVersion: 1 })).result);
  assert.equal(upstream('getTransaction'), 2, 'finalized was asked for: the young body is not enough');
  assert.equal(g.status().cache.young, 1);
  done();
});

test('young bodies settle to disk when finalized, wait while confirmed, and are dropped when unknown at 90 s', async () => {
  const clock = { t: Date.now() }, start = Math.floor(clock.t / 1000);
  const statuses = { F: { confirmationStatus: 'finalized', err: null }, C: { confirmationStatus: 'confirmed', err: null } };
  const { cache, get, upstream, g, rpc, done } = await boot({ F: { version: 0, blockTime: start }, C: { version: 0, blockTime: start }, U: { version: 0, blockTime: start } }, { statuses, clock });
  const cfg = { maxSupportedTransactionVersion: 0, commitment: 'confirmed' };
  for (const s of ['F', 'C', 'U']) await get(s, cfg);
  assert.equal(cache.status().young, 3);
  await g.settleYoung();
  assert.equal(upstream('getSignatureStatuses'), 0, 'nothing is checked before 30 s');
  clock.t += 31_000;
  await g.settleYoung();
  const st = g.status().cache;
  assert.deepEqual([st.young, st.settled, st.dropped], [2, 1, 0]);
  assert.deepEqual(rpc.bodies.find(b => b.method === 'getSignatureStatuses').params, [['F', 'C', 'U'], { searchTransactionHistory: true }]);
  assert.ok((await get('F', { maxSupportedTransactionVersion: 0 })).result, 'finalized: on disk, served to any commitment');
  assert.equal(upstream('getTransaction'), 3);
  clock.t += 60_000;   // 91 s old
  await g.settleYoung();
  const end = g.status().cache;
  assert.deepEqual([end.young, end.settled, end.dropped], [1, 1, 1], 'C still waits, U is dropped');
  assert.equal(cache.lookup('U', cfg), null);
  done();
});

test('the young cap keeps the newest 3,000; status checks go out 256 at a time', async () => {
  const clock = { t: Date.now() };
  const { cache, g, rpc, done } = await boot({}, { clock });
  const body = { slot: 1, blockTime: Math.floor(clock.t / 1000), meta: {}, version: 0 };
  for (let i = 0; i < 3001; i++) cache.store(`s${i}`, { maxSupportedTransactionVersion: 0 }, body);
  assert.equal(cache.status().young, 3000);
  assert.equal(cache.lookup('s0', { maxSupportedTransactionVersion: 0, commitment: 'confirmed' }), null, 'the oldest went first');
  assert.ok(cache.lookup('s3000', { maxSupportedTransactionVersion: 0, commitment: 'confirmed' }));
  clock.t += 31_000;
  await g.settleYoung();
  const sizes = rpc.bodies.filter(b => b.method === 'getSignatureStatuses').map(b => b.params[0].length);
  assert.equal(sizes.length, 12);
  assert.ok(sizes.every(n => n <= 256));
  assert.equal(sizes.reduce((a, b) => a + b, 0), 3000);
  done();
});

test('an old body goes straight to disk, and a body is stored with its version', async () => {
  const { cache, get, done } = await boot({ L: { version: 'legacy', blockTime: OLD } });
  await get('L');
  assert.equal(cache.status().young, 0);
  assert.equal(cache.readDisk('L|json').version, 'legacy', 'normalised to legacy when the answer had none');
  done();
});
