// Review 3, T4: a baseline waits briefly for a slot at or after the ack, so it can anchor by slot instead of by block
// time with its 2 s allowance (which replayed the seconds before a subscription on a busy coin).
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

async function boot(chainOpts) {
  const c = await fakeChain({ autoSlot: false, ...chainOpts }), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, tickMs: 100 } });
  const a = await connect(s.port);
  const sigs = () => a.got.map(m => m.params.result.value.signature);
  return { c, s, a, sigs, done: async () => { a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const row = (c, signature, slot) => c.txs.push({ signature, slot, blockTime: Math.floor(Date.now() / 1000) - 1, err: null });

test('first slot 400 ms after the ack: the baseline waits for it, takes the slot path, and replays nothing from before', async () => {
  const { c, s, a, sigs, done } = await boot();
  row(c, 'pre1', 100); row(c, 'pre2', 101);   // a second before the subscription: inside the block-time allowance
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await sleep(400);
  assert.equal(sub.baselined, undefined, 'ticks every 100 ms, but no baseline before a slot');
  c.slot(111);
  await until(() => sub.baselined, 3000);
  assert.ok(sub.ackSlot >= 107 && sub.ackSlot <= 109, `slot path: ${sub.ackSlot}`);
  assert.equal(sub.sweptTo, 'pre2');
  row(c, 'post', 112);   // missed by the socket after the ack
  await s.hub.repair(sub);
  await until(() => sigs().length === 1);
  await sleep(100);
  assert.deepEqual(sigs(), ['post']);
  await done();
});

test('with no slot at all, the baseline goes ahead 1.5 s after the ack', async () => {
  const { s, a, done } = await boot();
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await sleep(1_200);
  assert.equal(sub.baselined, undefined);
  assert.equal(await until(() => sub.baselined, 2000), true);
  assert.ok(Date.now() - sub.ackedAt >= 1_500);
  await done();
});

test('a refused heartbeat does not hold the baseline', async () => {
  const { s, a, done } = await boot({ reject: m => (m.method === 'slotSubscribe' ? { code: -32601, message: 'Method not found' } : null) });
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  assert.equal(await until(() => sub.baselined, 1000), true);
  assert.ok(Date.now() - sub.ackedAt < 1_000);
  await done();
});
