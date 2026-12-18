// Load acceptance against the limits the public endpoint states (measured 2026-11-10): getSignaturesForAddress 10 per
// 10 s, refused calls counted. The fake upstream enforces exactly that and answers 429 past it. Runs about 60 s, in its
// own file so it overlaps the other test files.
//
// Until round 2 this test ran 150 subscriptions against methodRps 3 (a wrong guess at the limit) and asked for every
// baseline within 90 s. At 10 per 10 s, 150 baselines need over 3 minutes, so the load is 20 subscriptions here.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { DEFAULT_UPSTREAMS } from '../src/pool.mjs';
import { start } from '../src/server.mjs';
import { fakeChain, fakeRpc, connect, until, tmp, sleep } from './helpers.mjs';

// Forwards to the fake chain and limits each method like the real endpoint (probed 2026-11-10): 10 per 10 s as a
// sliding-window counter (last fixed window's count times the part still inside the last 10 s, plus this window's),
// refused calls counted too. Counts what it refuses.
async function strictRpc(target) {
  const windows = new Map();   // method -> { at: window index, cur, prev }
  let refused = 0;
  const rpc = await fakeRpc(async m => {
    const now = Date.now(), at = Math.floor(now / 10_000), f = (now % 10_000) / 10_000;
    let w = windows.get(m.method) || { at, cur: 0, prev: 0 };
    if (w.at !== at) w = { at, cur: 0, prev: w.at === at - 1 ? w.cur : 0 };
    windows.set(m.method, w);
    const over = w.prev * (1 - f) + w.cur + 1 > 10;
    w.cur++;
    if (over) { refused++; return { status: 429, body: { jsonrpc: '2.0', id: m.id, error: { code: 429, message: 'Too many requests for a specific RPC call' } } }; }
    const r = await (await fetch(target, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(m) })).json();
    return { result: r.result };
  });
  return { rpc, refused: () => refused };
}

test('20 subscriptions at 10 per 10 s: no 429, no BusyError, all baselined, a site call served in under 1.5 s', { timeout: 150_000 }, async () => {
  const c = await fakeChain(), dir = tmp(), strict = await strictRpc(c.rpc.url);
  const s = await start({ port: 0, upstreams: [{ ...DEFAULT_UPSTREAMS[0], url: strict.rpc.url }], wsUrl: c.url, dataDir: dir });
  const a = await connect(s.port);
  const acks = await Promise.all(Array.from({ length: 20 }, (_, i) => a.send(i + 1, 'logsSubscribe', [{ mentions: [`W${i}`] }, { commitment: 'confirmed' }])));
  assert.ok(acks.every(x => typeof x.result === 'number'));
  const t0 = Date.now(), waits = [];
  // A site asks every 6 s: at most 2 in one window, the 2 that background work leaves.
  while (Date.now() - t0 < 45_000) {
    await sleep(6_000);
    const t = Date.now();
    const res = await s.gateway.rpc('getSignaturesForAddress', [`SITE${waits.length}`, { limit: 20 }]);
    assert.deepEqual(res, { result: [] });
    waits.push(Date.now() - t);
  }
  assert.equal(await until(() => s.hub.status().unbaselined === 0, 30_000), true, `unbaselined: ${s.hub.status().unbaselined}`);
  const h = s.hub.status();
  assert.equal(strict.refused(), 0, 'never sent past the window');
  assert.equal(s.pool.busy, 0, 'no BusyError');
  assert.equal(h.repairFailures, 0, h.lastRepairError);
  assert.ok(h.roomWaits > 0, 'passes waited for room in the hub');
  assert.ok(Math.max(...waits) < 1500, `site calls waited ${waits.join(', ')} ms`);
  console.log(`# all 20 baselined by ${Math.round((Date.now() - t0) / 1000)} s; site waits max ${Math.max(...waits)} ms; hub room waits ${h.roomWaits}`);
  a.ws.close();
  await s.stop(); strict.rpc.close(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
