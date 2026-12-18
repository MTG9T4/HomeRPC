import test from 'node:test';
import assert from 'node:assert/strict';
import { Gateway } from '../src/gateway.mjs';
import { start } from '../src/server.mjs';
import { rmSync } from 'node:fs';
import { fakeChain, tmp, up, until } from './helpers.mjs';

test('signature and full history preserve indexes including zero without synthesizing positions', async () => {
  const g = new Gateway({ pool: {} });
  g.signatures = async () => [0, 4, null, undefined].map((transactionIndex, signature) => ({ signature, transactionIndex }));
  g.transaction = async ([i]) => ({ result: { transactionIndex: [7, undefined, 0, undefined][i] } });
  try {
    for (const [transactionDetails, expected] of [['signatures', [0, 4, null, null]], ['full', [0, 4, 0, null]]]) {
      const { result } = await g.rpc('getTransactionsForAddress', ['coin', { transactionDetails }]);
      assert.deepEqual(result.data.map(r => r.transactionIndex), expected);
    }
  } finally { g.stop(); }
});

test('track warms an empty mint and flags a missed feed only with evidence and a healthy heartbeat', async t => {
  const c = await fakeChain(), dir = tmp(), mint = 'A'.repeat(32);
  const s = await start({ port: 0, dataDir: dir, upstreams: [up('test', c.rpc.url)], wsUrl: c.url,
    hubOptions: { tickMs: 60000, settleMs: 0 }, journalOptions: { tickMs: 0 } });
  t.after(async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  await s.tracker.track(mint);
  const hub = s.hub, sub = [...hub.subs.values()][0];
  await until(() => sub.lane.lastSlotAt);
  await hub.repair(sub);
  sub.feedSince -= 40000;
  assert.deepEqual(hub.status().silentFeeds, []);
  c.add('missing', { stream: false }).blockTime = Math.floor(Date.now() / 1000) - 2;
  await hub.repair(sub);
  assert.equal(hub.status().silentFeeds[0].address, mint);
  assert.equal(hub.status().silentFeeds[0].missed, 1);
  sub.lane.lastSlotAt -= 60000;
  assert.deepEqual(hub.status().silentFeeds, []);
  c.slot(100);
  c.add('back');
  assert.ok(await until(() => sub.seen.has('back')));
  assert.deepEqual(hub.status().silentFeeds, []);
});
