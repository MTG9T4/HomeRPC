import test from 'node:test';
import assert from 'node:assert/strict';
import { Gateway } from '../src/gateway.mjs';
import { Pool, DEFAULT_UPSTREAMS } from '../src/pool.mjs';
import { TxCache } from '../src/cache.mjs';
import { validateConfig } from '../src/upstreams.mjs';
import { fakeRpc, up } from './helpers.mjs';

const cfg = { transactionDetails: 'full', commitment: 'finalized', maxSupportedTransactionVersion: 1 };
const tx = i => ({ transaction: { signatures: ['s' + i], message: { accountKeys: ['a'] } },
  meta: { err: i % 2 ? null : { failed: 1 }, rewards: [], fee: JSON.rawJSON('18446744073709551615') },
  version: ['legacy', 0, 1][i % 3] });
const body = i => ({ ...tx(i), slot: 100, blockTime: 10, transactionIndex: i });
function makeRows(n) {
  return Array.from({ length: n }, (_, i) => ({ slot: 100, signature: 's' + i,
    confirmationStatus: 'finalized', blockTime: 10, err: tx(i).meta.err, transactionIndex: i })).reverse();
}
async function fixture(t, denseHistory = true) {
  const f = { rows: makeRows(32), transactions: Array.from({ length: 32 }, (_, i) => tx(i)) };
  const fake = await fakeRpc(({ method, params }) => {
    if (method === 'getSignaturesForAddress') return { result: f.rows };
    if (method === 'getBlock') return f.bad ?? { result: { blockTime: 10, transactions: f.transactions } };
    return { result: body(Number(params[0].slice(1))) };
  });
  const pool = new Pool([up('mock', fake.url)]), cache = new TxCache(':memory:');
  const g = new Gateway({ pool, cache, denseHistory });
  t.after(() => { g.stop(); pool.stop(); cache.close(); fake.close(); });
  return Object.assign(f, { g, fake, ask: (o = {}) => g.rpc('getTransactionsForAddress', ['a', { ...cfg, ...o }]) });
}

test('32 finalized misses replace 32 reads with one bounded block, exact u64, distinct positions and no cache writes', async t => {
  const plain = await fixture(t, false), dense = await fixture(t);
  const before = await plain.ask(), after = await dense.ask();
  assert.equal(before.result.data.length, 32);
  assert.equal(plain.fake.calls.length, 33);
  assert.deepEqual(dense.fake.calls, ['getSignaturesForAddress', 'getBlock']);
  assert.equal(JSON.stringify(after.result.data), JSON.stringify(dense.rows.map(r => body(r.transactionIndex))));
  assert.equal(dense.g.cache.puts, 0);
  assert.equal(dense.g.status().denseHistory.bodies, 32);
  assert.equal(dense.fake.bodies[1].params[1].rewards, true);
  assert(dense.g.holders.window[0].bytes > 0);
  await dense.g.rpc('getTransaction', ['s0', cfg]);
  assert.equal(dense.fake.calls.at(-1), 'getTransaction');
});

test('filters, misses, encoding, finality and holder reservations gate block reads', async t => {
  assert.throws(() => validateConfig({ denseHistory: 'yes' }));
  for (const o of [{ limit: 31 }, { filters: { status: 'succeeded' } }, { commitment: 'confirmed' }, { encoding: 'jsonParsed' },
    { skip: 'unsettled' }, { skip: 'cached' }, { skip: 'busy' }, { skip: 'bytes' }]) {
    const f = await fixture(t);
    if (o.skip === 'unsettled') f.rows[0].confirmationStatus = 'confirmed';
    if (o.skip === 'cached') f.g.cache.store('s0', cfg, body(0));
    if (o.skip === 'busy') f.g.holders.running = true;
    if (o.skip === 'bytes') f.g.holders.window.push({ at: Date.now(), bytes: 59 * 2 ** 20 });
    await f.ask(o);
    assert(!f.fake.calls.includes('getBlock'));
  }
  const p = new Pool([DEFAULT_UPSTREAMS[0]]);
  const g = new Gateway({ pool: p, denseHistory: true });
  assert.equal(p.upstreams[0].bucket('getBlock').max, 6);
  p.upstreams[0].learn('getBlock', new Headers({ 'x-ratelimit-method-limit': '100' }));
  assert.equal(p.upstreams[0].bucket('getBlock').max, 6);
  g.stop();
});

test('skipped, throttled, malformed, oversized and wrong-ID blocks fall back once', async t => {
  for (const bad of [{ result: null }, { error: { code: -32007 } }, { status: 429 }, { id: 4, result: {} },
    { result: { blockTime: 10, transactions: [], pad: 'x'.repeat(4 * 2 ** 20) } }]) {
    const f = await fixture(t);
    f.bad = bad;
    const out = await f.ask();
    assert.equal(out.result.data.length, 32);
    assert.equal(f.fake.calls.filter(m => m === 'getBlock').length, 1);
    assert.equal(f.fake.calls.filter(m => m === 'getTransaction').length, 32);
  }
});

test('newer version, missing rewards, disagreement and absent signature use individual reads only for affected rows', async t => {
  const f = await fixture(t);
  f.transactions[1].version = 2;
  delete f.transactions[2].meta.rewards;
  f.rows[0].transactionIndex = 9;
  f.transactions[3] = tx(99);
  const out = await f.ask();
  assert.equal(out.result.data.length, 32);
  assert.equal(f.g.cache.puts, 4);
  assert.equal(f.g.dense.stats.bodies, 28);
});
