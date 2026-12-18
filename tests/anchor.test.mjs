// Review 2, R3: the baseline is anchored at the ack, so a row the socket misses before the baseline runs is compared.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

// Rows get slot = their index + 1 in this fake chain, and block time an hour ago unless given.
async function boot(chainOpts) {
  const c = await fakeChain(chainOpts), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, tickMs: 100 } });
  const a = await connect(s.port);
  return { c, s, a, done: async () => { a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const sigs = a => a.got.map(m => m.params.result.value.signature);

test('slot path: a row missed 100 ms after the ack is delivered once; a row from before the ack never is', async () => {
  const { c, s, a, done } = await boot();
  const warm = await a.send(1, 'logsSubscribe', [{ mentions: ['WARM'] }, {}]);   // opens the lane and its heartbeat
  await until(() => s.hub.light.beatId !== null);
  await a.send(9, 'logsUnsubscribe', [warm.result]);   // the fake chain ignores addresses, so only COIN may listen
  c.add('before1', { stream: false }); c.add('before2', { stream: false });   // slots 1, 2: missed, but before the ack
  c.slot(3);
  await until(() => s.hub.light.lastSlot === 3);
  await a.send(2, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = s.hub.subs.get('logsSubscribe' + JSON.stringify([{ mentions: ['COIN'] }, {}]));
  assert.equal(sub.ackSlot, 3);
  await sleep(100);
  c.add('early', { stream: false });   // slot 3, after the ack, before the baseline
  await until(() => sub.baselined, 3000);
  assert.equal(sub.sweptTo, 'before2', 'anchored at the newest row before the ack slot');
  await until(() => sigs(a).includes('early'), 3000);
  for (let i = 0; i < 3; i++) await s.hub.repair(sub);
  await sleep(100);
  assert.deepEqual(sigs(a), ['early'], 'once, and nothing from before the ack');
  await done();
});

test('late slot: acked before the socket\'s first slot, the anchor is wound back from the first slot that arrives', async () => {
  const { c, s, a, done } = await boot({ autoSlot: false });
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  assert.equal(sub.ackSlot, null, 'no slot yet on a fresh socket');
  await until(() => s.hub.light.beatId !== null);
  c.add('old', { stream: false });   // slot 1: before the wound-back anchor, and there before any baseline can run
  c.slot(50);
  await until(() => sub.ackSlot !== null);
  assert.ok(sub.ackSlot <= 50 - 2 && sub.ackSlot >= 50 - 4, `wound back by the time since the ack and 2 slots: ${sub.ackSlot}`);
  await until(() => sub.baselined, 3000);
  await sleep(300);
  assert.equal(sub.sweptTo, 'old', 'the checkpoint, so it is not replayed');
  assert.equal(a.got.length, 0);
  await done();
});

test('block time path: without any slot, a row from before the ack is not replayed and one after it is', async () => {
  const { c, s, a, done } = await boot({ autoSlot: false });
  const now = Math.floor(Date.now() / 1000);
  c.txs.push({ signature: 'old', slot: 1, blockTime: now - 60, err: null });
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  assert.equal(sub.ackSlot, null);
  sub.ackSlotLate = true;   // no late slot either: the heartbeat in this fake is silent anyway
  c.txs.push({ signature: 'early', slot: 2, blockTime: now + 1, err: null });
  await until(() => sub.baselined, 3000);
  assert.equal(sub.sweptTo, 'old');
  await until(() => sigs(a).includes('early'), 3000);
  await s.hub.repair(sub);
  await sleep(100);
  assert.deepEqual(sigs(a), ['early']);
  await done();
});

test('a short history with nothing before the ack is all compared, not marked truncated', async () => {
  const { c, s, a, done } = await boot();
  await a.send(1, 'logsSubscribe', [{ mentions: ['NEWCOIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  sub.ackSlot = 0;   // every row is after the ack
  c.add('first-buy', { stream: false });
  await until(() => sub.baselined, 3000);
  assert.equal(sub.sweptTo, null);
  assert.equal(await until(() => sigs(a).includes('first-buy'), 3000), true);
  assert.equal(s.hub.status().repairTruncated, 0);
  await done();
});

test('a late baseline with more than 1,000 rows since the ack sets truncated', async () => {
  const { c, s, a, done } = await boot();
  await a.send(1, 'logsSubscribe', [{ mentions: ['HOT'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  sub.ackSlot = 0;
  for (let i = 0; i < 1_200; i++) c.add(`r${i}`);
  await until(() => sub.baselined, 3000);
  assert.equal(sub.sweptTo, 'r200', 'the oldest row of the page');
  assert.equal(s.hub.status().repairTruncated, 1);
  assert.deepEqual(s.hub.status().truncated, ['HOT']);
  await done();
});
