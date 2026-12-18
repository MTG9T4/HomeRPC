// Item 2: a row history lists but getTransaction can't serve yet stays pending instead of being lost.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { Hub } from '../src/hub.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

async function boot(chainOpts) {
  const c = await fakeChain(chainOpts), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()].find(x => x.mention === 'COIN');
  await until(() => sub.baselined);
  return { c, s, a, sub, done: async () => { a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}

test('a missed row that answers null once is delivered by the next pass, and the checkpoint still moves', async () => {
  const { c, s, a, sub, done } = await boot({ nullFirst: { lost: 1 } });
  c.add('lost', { stream: false });
  await s.hub.repair(sub);
  assert.equal(a.got.length, 0);
  assert.equal(sub.sweptTo, 'lost', 'the checkpoint advances past a pending row');
  assert.equal(s.hub.status().pending, 1);
  c.add('later', { stream: false });
  await s.hub.repair(sub);
  await until(() => a.got.length === 2);
  assert.deepEqual(a.got.map(m => m.params.result.value.signature), ['lost', 'later'], 'pending rows go first, in order');
  assert.equal(s.hub.status().pending, 0);
  assert.equal(s.hub.recovered, 2);
  assert.equal(s.hub.unrecovered, 0);
  await done();
});

test('a row that stays null for 6 tries counts as unrecovered and is dropped', async () => {
  const { c, s, a, sub, done } = await boot({ nullFirst: { gone: 100 } });
  c.add('gone', { stream: false });
  for (let i = 0; i < 5; i++) { await s.hub.repair(sub); assert.equal(s.hub.unrecovered, 0, `still pending after try ${i + 1}`); }
  await s.hub.repair(sub);
  assert.equal(s.hub.unrecovered, 1);
  assert.equal(s.hub.status().pending, 0);
  await s.hub.repair(sub);
  assert.equal(s.hub.unrecovered, 1, 'not retried after giving up');
  assert.equal(a.got.length, 0);
  await done();
});

test('a pending row that arrives on the live socket is not delivered twice', async () => {
  const { c, s, a, sub, done } = await boot({ nullFirst: { late: 1 } });
  c.add('late', { stream: false });
  await s.hub.repair(sub);
  s.hub.deliver(sub, { context: { slot: 1 }, value: { signature: 'late', err: null, logs: [] } });
  await s.hub.repair(sub);
  await sleep(50);
  assert.equal(a.got.length, 1);
  assert.equal(s.hub.status().pending, 0);
  await done();
});

test('the pending map is capped at 500 per subscription, oldest dropped first', async () => {
  const gateway = { transaction: async () => ({ result: null }) };
  const hub = new Hub({ url: 'ws://127.0.0.1:9', gateway, sweepMs: 100_000 });
  const s = { pending: new Map(), seen: new Map(), clients: new Map(), method: 'logsSubscribe' };
  for (let i = 0; i < 510; i++) await hub.recover(s, `s${i}`, i);
  assert.equal(s.pending.size, 500);
  assert.equal(hub.unrecovered, 10);
  assert.equal(s.pending.has('s9'), false);
  assert.equal(s.pending.has('s10'), true);
  hub.stop();
});
