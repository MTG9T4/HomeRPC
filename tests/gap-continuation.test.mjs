import test from 'node:test';
import assert from 'node:assert/strict';
import { Hub } from '../src/hub.mjs';

function fixture(t, size = 12000) {
  const rows = Array.from({ length: size + 1 }, (_, i) => ({ signature: 's' + i, slot: size + 1 - i, blockTime: 1 }));
  const sent = [], calls = [];
  const gateway = {
    signatures: async (_, opts, wait) => {
      calls.push({ ...opts, ...wait });
      const from = opts.before ? rows.findIndex(r => r.signature === opts.before) + 1 : 0;
      return rows.slice(from, from + opts.limit);
    },
    transaction: async () => ({ result: { meta: { logMessages: ['repaired'] } } }),
  };
  const hub = new Hub({ url: 'ws://127.0.0.1:9', gateway, tickMs: 100000 });
  t.after(() => hub.stop());
  const s = { method: 'logsSubscribe', mention: 'coin', baselined: true, interval: 20000,
    seen: new Map(rows.map(r => [r.signature, true])), queued: new Set(), backlog: [], pending: new Map(),
    clients: new Map([[1, { send: m => sent.push(m.params.result.value.signature) }]]) };
  hub.checkpoint(s, rows.at(-1));
  return { hub, s, rows, sent, calls, gateway };
}

test('a truncated pass revisits older misses with spare capacity and still follows the head', async t => {
  const { hub, s, sent, rows, calls } = fixture(t);
  for (const i of [3, 10003, 11998, 11999, 12000]) s.seen.delete('s' + i);
  rows[11999].err = 'failed';
  await hub.pass(s);
  assert.equal(calls.reduce((n, c) => n + c.limit, 0), 10000);
  assert.deepEqual(sent, ['s3']);
  calls.length = 0;
  rows.unshift({ signature: 'new', slot: 12002, blockTime: 1 });
  await hub.pass(s);
  assert.equal(calls[0].before, undefined);
  assert.equal(calls[1].before, 's9999');
  assert.equal(calls[1].maxWaitMs, 0);
  assert.equal(calls[1].priority, 'background');
  assert.equal(s.sweptTo, 'new');
  assert.deepEqual(sent, ['s3', 'new', 's10003']);
  await hub.pass(s);
  await hub.pass(s);
  assert.deepEqual(sent, ['s3', 'new', 's10003', 's11998']);
  assert.equal(hub.gaps.completed, 1);
  assert.equal(hub.gaps.queued, 2);
  assert.equal(s.gap, null);
});

test('no room defers older work, a failed page cannot prevent fresh delivery, and retry keeps its cursor', async t => {
  const { hub, s, sent, rows, gateway } = fixture(t, 10500);
  s.seen.delete('s10200');
  await hub.pass(s);
  hub.room = () => false;
  await hub.pass(s);
  assert.equal(s.dueNow, false);
  assert.equal(s.gap.attempts, 0);
  hub.room = () => true;
  const fetch = gateway.signatures;
  gateway.signatures = (...args) => { if (args[1].before) throw new Error('busy'); return fetch(...args); };
  rows.unshift({ signature: 'new', slot: 10502, blockTime: 1 });
  await hub.pass(s);
  assert.deepEqual(sent, ['new']);
  assert.equal(hub.gaps.failures, 1);
  assert.equal(s.gap.before, 's9999');
  gateway.signatures = fetch;
  await hub.pass(s);
  assert.deepEqual(sent, ['new', 's10200']);
});

test('an older scan stops at the old slot if the checkpoint disappeared', async t => {
  const { hub, s, sent, rows } = fixture(t, 10002);
  await hub.pass(s);
  rows.pop();
  rows.push({ signature: 'preexisting', slot: 0, blockTime: 1 });
  await hub.pass(s);
  assert.deepEqual(sent, []);
  assert.equal(hub.gaps.completed, 1);
});

test('a pruned duplicate filter or ten failed attempts abandons the older scan', async t => {
  const { hub, s, gateway } = fixture(t, 10500);
  await hub.pass(s);
  const gap = s.gap;
  s.prunes = 1;
  await hub.pass(s);
  assert.equal(s.gap, null);
  s.gap = { ...gap, prunes: 1 };
  const fetch = gateway.signatures;
  gateway.signatures = (...args) => { if (args[1].before) throw new Error('busy'); return fetch(...args); };
  for (let i = 0; i < 11; i++) await hub.pass(s);
  assert.equal(hub.gaps.failures, 10);
  assert.equal(hub.gaps.abandoned, 2);
  assert.equal(s.gap, null);
});

test('late baseline includes the temporary checkpoint but stops before the ack slot', async t => {
  const { hub, s, sent, rows } = fixture(t, 1400);
  Object.assign(s, { baselined: false, ackSlot: rows[1199].slot });
  for (const i of [2, 999, 1199, 1200]) s.seen.delete('s' + i);
  await hub.pass(s);
  assert.equal(s.sweptTo, 's999');
  assert.deepEqual(sent, []);
  await hub.pass(s);
  await hub.pass(s);
  assert.deepEqual(sent, ['s2', 's1199', 's999']);
  assert.equal(hub.gaps.completed, 1);
});

test('late baseline without a slot freezes the ack time and stops at the skew boundary', async t => {
  const { hub, s, sent, rows } = fixture(t, 1400);
  Object.assign(s, { baselined: false, ackSlot: null, ackedAt: 102000 });
  rows.forEach((r, i) => { r.blockTime = i < 1100 ? 101 : 100; });
  for (const i of [1099, 1100]) s.seen.delete('s' + i);
  await hub.pass(s);
  s.ackSlot = 0;
  await hub.pass(s);
  assert.deepEqual(sent, ['s1099']);
  assert.equal(hub.gaps.completed, 1);
});
