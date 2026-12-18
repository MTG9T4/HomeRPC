// Review 3, T2: history passes never send `until`; they read newest first and stop at the checkpoint themselves.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp } from './helpers.mjs';

async function boot({ before = 0 } = {}) {
  const c = await fakeChain(), dir = tmp();
  for (let i = 0; i < before; i++) c.add(`old${i}`, { stream: false });
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  await until(() => !sub.dueNow && !sub.repairing, 3000);   // the pass due right after the baseline
  const history = () => c.rpc.bodies.filter(m => m.method === 'getSignaturesForAddress').map(m => m.params[1]);
  const sigs = () => a.got.map(m => m.params.result.value.signature);
  return { c, s, a, sub, history, sigs, done: async () => { a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}

test('checkpoint in the first page: one call of the hinted size, and the hint follows the rows found', async () => {
  const { c, s, sub, history, sigs, done } = await boot({ before: 5 });
  assert.equal(sub.sweptTo, 'old4');
  const n0 = history().length;
  for (let i = 0; i < 30; i++) c.add(`r${i}`, { stream: i !== 10 && i !== 20 });
  await until(() => sigs().length === 28);
  await s.hub.repair(sub);
  const calls = history().slice(n0);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].limit, 50, 'the hint left by the empty pass right after the baseline');
  assert.equal(await until(() => sigs().includes('r10') && sigs().includes('r20')), true);
  assert.equal(sub.firstPage, 2 * 30 + 20);
  assert.equal(sub.sweptTo, 'r29');
  assert.equal(history().some(o => 'until' in o), false, 'never until');
  await done();
});

test('checkpoint on a later page: continues with before and limit 1000', async () => {
  const { c, s, sub, history, sigs, done } = await boot({ before: 3 });
  const n0 = history().length;
  for (let i = 0; i < 1_500; i++) c.add(`r${i}`, { stream: i !== 7 });
  await until(() => sigs().length === 1_499, 10_000);
  await s.hub.repair(sub);
  const calls = history().slice(n0);
  assert.ok(calls.length >= 2);
  assert.equal(calls[0].before, undefined);
  assert.ok(calls.slice(1).every(o => o.limit === 1000 && typeof o.before === 'string'));
  assert.equal(await until(() => sigs().includes('r7')), true);
  assert.equal(sub.lastRows, 1_500);
  assert.equal(sub.firstPage, 1000, 'clamped');
  assert.equal(history().some(o => 'until' in o), false);
  await done();
});

test('a null checkpoint (no history at baseline) reads to the end of history', async () => {
  const { c, s, sub, history, sigs, done } = await boot();
  assert.equal(sub.sweptTo, null);
  c.add('first-buy', { stream: false }); c.add('second', { stream: false });
  await s.hub.repair(sub);
  await until(() => sigs().length === 2);
  assert.deepEqual(sigs(), ['first-buy', 'second']);
  assert.equal(sub.sweptTo, 'second');
  assert.equal(history().some(o => 'until' in o), false);
  await done();
});

test('the checkpoint not found within the cap is truncated', { timeout: 60_000 }, async () => {
  const { c, s, sub, history, sigs, done } = await boot({ before: 2 });
  for (let i = 0; i < 10_200; i++) c.add(`r${i}`);
  await until(() => sigs().length === 10_200, 20_000);
  await s.hub.repair(sub);
  assert.equal(s.hub.status().repairTruncated, 1);
  assert.equal(sub.lastRows, 10_000);
  assert.equal(history().some(o => 'until' in o), false);
  await done();
});

test('a checkpoint row that vanished from history stops the walk at its slot, so older rows are not replayed', async () => {
  const { c, s, sub, sigs, done } = await boot({ before: 4 });
  assert.equal(sub.sweptTo, 'old3');
  c.txs.splice(c.txs.findIndex(t => t.signature === 'old3'), 1);   // forked out, or missing on a lagging backend
  c.add('new', { stream: false });
  await s.hub.repair(sub);
  await until(() => sigs().length === 1);
  assert.deepEqual(sigs(), ['new'], 'old0..old2 stay unreplayed');
  await done();
});
