// Review 3, T3: a pass fetches everything new at once and then recovers a bounded amount, so one hot coin can't make a
// pass run for half a minute and the next one read further back.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

async function boot() {
  const c = await fakeChain(), dir = tmp(), lines = [];
  c.add('old', { stream: false });
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, tickMs: 100_000 }, log: t => lines.push(t) });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  // The ticker is parked here: passes run only when the test says so. One tick starts the baseline, but only once the
  // lane has seen a slot after the ack (or 1.5 s passed); ticking before that would start nothing.
  await until(() => s.hub.baselineReady(sub, Date.now()));
  s.hub.tick();
  assert.equal(await until(() => sub.baselined), true, 'baselined before the test adds rows');
  await sleep(50);
  const sigs = () => a.got.map(m => m.params.result.value.signature);
  return { c, s, a, sub, lines, sigs, done: async () => { a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}

test('9,000 rows with 300 missing: all recovered over several bounded passes, no truncation', { timeout: 60_000 }, async () => {
  const { c, s, sub, sigs, done } = await boot();
  const missing = new Set(Array.from({ length: 300 }, (_, i) => i * 30 + 7));
  for (let i = 0; i < 9_000; i++) c.add(`r${i}`, { stream: !missing.has(i) });
  await until(() => sigs().length === 8_700, 20_000);
  const passes = [];
  for (let i = 0; i < 20 && (sub.backlog.length || i === 0); i++) {
    const before = s.hub.recovered, t = Date.now();
    await s.hub.pass(sub);
    passes.push({ recovered: s.hub.recovered - before, ms: Date.now() - t, dueNow: sub.dueNow, backlog: sub.backlog.length });
  }
  assert.equal(passes[0].backlog, 260, 'the first pass fetched all 300 and recovered 40');
  assert.ok(passes.every(p => p.recovered <= 40 && p.ms < 8_500), JSON.stringify(passes));
  assert.ok(passes.slice(0, -1).every(p => p.dueNow), 'due again at once while anything is left');
  assert.equal(passes.length, 8);
  assert.equal(passes.at(-1).dueNow, false);
  await until(() => sigs().length === 9_000, 5000);
  assert.equal(new Set(sigs()).size, 9_000, 'every row once');
  assert.equal(s.hub.status().repairTruncated, 0);
  assert.equal(s.hub.status().backlog, 0);
  assert.equal(sub.truncated, undefined);
  assert.equal(sub.sweptTo, 'r8999', 'the checkpoint moved on the first pass');
  await done();
});

test('the checkpoint moves before draining, so the next pass reads only what is new', async () => {
  const { c, s, sub, done } = await boot();
  for (let i = 0; i < 100; i++) c.add(`m${i}`, { stream: false });
  await s.hub.pass(sub);
  assert.equal(sub.sweptTo, 'm99');
  assert.equal(sub.backlog.length, 60);
  c.add('fresh', { stream: false });
  await s.hub.pass(sub);
  assert.equal(sub.lastRows, 1, 'one new row fetched, not the 60 still waiting');
  await done();
});

test('a recovery that throws leaves its row at the head for the next pass', async () => {
  const { c, s, sub, sigs, done } = await boot();
  c.add('x1', { stream: false }); c.add('x2', { stream: false });
  const real = s.gateway.transaction;
  s.gateway.transaction = () => { throw new Error('busy'); };
  assert.equal(await s.hub.repair(sub), false);
  assert.deepEqual(sub.backlog.map(x => x.sig), ['x1', 'x2']);
  assert.equal(sub.sweptTo, 'x2');
  s.gateway.transaction = real;
  await s.hub.pass(sub);
  await until(() => sigs().length === 2);
  assert.deepEqual(sigs(), ['x1', 'x2']);
  await done();
});

test('a pass stops recovering after 8 s', { timeout: 30_000 }, async () => {
  const { c, s, sub, done } = await boot();
  for (let i = 0; i < 40; i++) c.add(`slow${i}`, { stream: false });
  const real = s.gateway.transaction.bind(s.gateway);
  s.gateway.transaction = async (...x) => { await sleep(400); return real(...x); };
  const t = Date.now();
  await s.hub.pass(sub);
  const ms = Date.now() - t;
  assert.ok(ms >= 8_000 && ms < 9_000, `${ms} ms`);
  assert.ok(sub.backlog.length > 0 && sub.backlog.length < 40);
  assert.equal(sub.dueNow, true);
  await done();
});

test('the backlog is capped at 5,000: the oldest rows are dropped as unrecovered and the coin is marked truncated', { timeout: 30_000 }, async () => {
  const { c, s, sub, lines, done } = await boot();
  for (let i = 0; i < 5_100; i++) c.add(`u${i}`, { stream: false });
  await s.hub.pass(sub);
  assert.equal(s.hub.unrecovered, 100);
  assert.equal(sub.backlog.length, 5_000 - 40);
  assert.equal(sub.backlog[0].sig, 'u140', 'u0..u99 dropped, u100..u139 recovered');
  assert.equal(sub.truncated, true);
  assert.ok(lines.some(l => /backlog for COIN over 5000: 100 oldest rows dropped unrecovered/.test(l)));
  assert.equal(s.hub.status().backlog, 4_960);
  await done();
});
