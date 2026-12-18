import test from 'node:test';
import assert from 'node:assert/strict';
import { Overflow, presets } from '../src/overflow.mjs';
import { join } from 'node:path';
import { rmSync, writeFileSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeRpc, tmp, until, up } from './helpers.mjs';
import { DEFAULT_UPSTREAMS } from '../src/pool.mjs';

const genesis = '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d';
const ref = { call: async m => ({ result: m === 'getSlot' ? 500000000 : genesis }) };
function fixture(fault) {
  let now = 10000;
  const calls = [];
  const lanes = new Overflow(presets([{ preset: 'local-node', port: 12345 }]), {
    now: () => now, pause: async ms => { now += ms; },
    fetcher: async (_, options) => {
      const { method, params } = JSON.parse(options.body);
      calls.push(method);
      const missing = params[0] === '1'.repeat(64);
      let result = method === 'getGenesisHash' ? genesis : method === 'getSlot' ? 500000000 :
        method === 'getBalance' ? { context: { slot: 500000001 }, value: 10 } :
        missing ? null : { slot: 482794448, transaction: { signatures: [params[0]] }, meta: { err: null } };
      if (fault === 'wrong network') result = 'other';
      if (fault === 'stale' && method === 'getSlot') result = 1;
      if (fault === 'pruned' && method === 'getTransaction') result = null;
      if (fault === 'bad null' && missing) result = {};
      return Response.json({ id: 1, jsonrpc: '2.0', result }, {
        status: fault === 'limited' || (fault === 'later' && calls.length > 5) ? 429 : 200,
        headers: fault === 'quota' ? { 'x-ratelimit-method-remaining': '0' } : {} });
    },
  });
  return { lanes, calls, advance: () => { now += 2000; } };
}

test('no lanes by default, no duplicate provider budget or arbitrary endpoint', () => {
  assert.deepEqual(presets(), []);
  assert.throws(() => presets([{ preset: 'solana-dev' }], DEFAULT_UPSTREAMS));
  assert.throws(() => presets([{ preset: 'local-node', port: 18899 }], [], 18899));
  assert.throws(() => presets([{ preset: 'local-node', port: 9000, url: 'invalid' }]));
  assert.equal(presets([{ preset: 'solana-dev' }])[0].name, 'solana-dev');
});

test('qualification fails closed on network, freshness, history, null, rate and quota failures', async () => {
  for (const fault of ['wrong network', 'stale', 'pruned', 'bad null', 'limited', 'quota']) {
    const { lanes, advance } = fixture(fault);
    await lanes.qualify(ref);
    advance();
    assert.equal(lanes.status()[0].state, 'rejected', fault);
    assert.equal(await lanes.tryRead({ method: 'getSlot' }), undefined);
  }
});

test('only qualified, rate-limited read methods get through and runtime failure closes the lane', async () => {
  const { lanes, calls, advance } = fixture();
  assert.equal(await lanes.tryRead({ method: 'getSlot' }), undefined);
  await lanes.qualify(ref);
  assert.equal(lanes.status()[0].state, 'ready');
  advance();
  for (const method of ['sendTransaction', 'requestAirdrop', 'simulateTransaction', 'getSignaturesForAddress', 'custom'])
    assert.equal(await lanes.tryRead({ method }), undefined);
  assert.equal(calls.length, 5);
  assert.equal((await lanes.tryRead({ method: 'getSlot', id: 0 })).id, 0);
  assert.equal(await lanes.tryRead({ method: 'getSlot' }), undefined);
  advance();
  assert.equal(await lanes.tryRead({ method: 'getTransaction', params: ['1'.repeat(64)] }), undefined);
  const later = fixture('later');
  await later.lanes.qualify(ref);
  later.advance();
  assert.equal(await later.lanes.tryRead({ method: 'getSlot' }), undefined);
  assert.equal(later.lanes.status()[0].state, 'rejected');
});

test('a local gateway sends a busy read to the qualified lane before the fallback', { timeout: 20000 }, async t => {
  const dir = tmp();
  const primary = await fakeRpc(m => ({ result: m.method === 'getGenesisHash' ? genesis : 500000000 }));
  const secondary = await fakeRpc(({ method, params }) => {
    if (method === 'getGenesisHash') return { result: genesis };
    if (method === 'getSlot') return { result: 500000001 };
    if (method === 'getBalance') return { result: { context: { slot: 500000001 }, value: 20 } };
    if (params[0] === '1'.repeat(64)) return { result: null };
    return { result: { slot: 482794448, transaction: { signatures: [params[0]] }, meta: { err: null } } };
  });
  const fallback = await fakeRpc(() => ({ result: 'spare' }));
  const overflow = [{ preset: 'local-node', port: Number(new URL(secondary.url).port) }];
  writeFileSync(join(dir, 'upstreams.json'), JSON.stringify({ overflow, fallback: { url: fallback.url, waitMs: 0 } }));
  const s = await start({ port: 0, dataDir: dir, upstreams: [up('primary', primary.url)], wsUrl: 'ws://127.0.0.1:9' });
  t.after(async () => {
    await s.stop(); secondary.close(); primary.close(); fallback.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const url = 'http://127.0.0.1:' + s.port;
  const stats = async () => (await (await fetch(url + '/status')).json()).overflow[0];
  assert.ok(await until(async () => (await stats()).state === 'ready', 12000));
  await new Promise(r => setTimeout(r, 1150));
  s.pool.upstreams[0].coolUntil.set('*', Date.now() + 60000);
  const post = method => fetch(url, { method: 'POST', body: JSON.stringify({ method, id: 2 }) }).then(r => r.json());
  assert.equal((await post('getSlot')).result, 500000001);
  assert.equal((await stats()).served, 1);
  assert.equal((await post('getVersion')).result, 'spare');
  assert.deepEqual(fallback.calls, ['getVersion']);
  assert.equal(secondary.calls.length, 6);
});
