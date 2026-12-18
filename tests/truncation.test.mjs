// Item 11: hot coins. A pass that cannot reach its checkpoint says so, and replays never duplicate.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

async function boot() {
  const c = await fakeChain(), dir = tmp(), lines = [];
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 }, log: t => lines.push(t) });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['HOT'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  const calls = [];
  const real = s.gateway.signatures.bind(s.gateway);
  s.gateway.signatures = (addr, opts, o) => { calls.push(opts); return real(addr, opts, o); };
  return { c, s, a, sub, lines, calls, done: async () => { a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const sigsOf = a => a.got.map(m => m.params.result.value.signature);

test('a pass reads up to 10 pages, and one that ends on a full page is counted, listed, logged and due again', { timeout: 60_000 }, async () => {
  const { c, s, a, sub, lines, calls, done } = await boot();
  // 10,500 rows since the checkpoint, the socket missed one in the newest 10,000.
  for (let i = 0; i < 10_500; i++) c.add(`r${i}`, { stream: i !== 10_200 });
  assert.equal(await until(() => a.got.length === 10_499, 20_000), true);
  await s.hub.repair(sub);
  assert.equal(calls.reduce((n, o) => n + o.limit, 0), 10_000, '10,000 rows, no more');
  assert.equal(calls.some(o => 'until' in o), false);
  const st = s.hub.status();
  assert.equal(st.repairTruncated, 1);
  assert.deepEqual(st.truncated, ['HOT']);
  assert.equal(sub.dueNow, true);
  assert.ok(lines.some(l => /^repair truncated for HOT: 10000 rows read without reaching the last checkpoint$/.test(l)));
  assert.equal(await until(() => sigsOf(a).includes('r10200')), true, 'the missed row inside the window is replayed');
  // The scheduler gives it the next slot instead of waiting sweepMs.
  calls.length = 0;
  assert.equal(await until(() => calls.length > 0, 3000), true);
  assert.equal(sub.dueNow, false);
  assert.equal(s.hub.status().repairTruncated, 1, 'a pass that reaches its checkpoint is not truncated');
  await done();
});

test('a pass under the cap is not truncated', async () => {
  const { c, s, a, sub, done } = await boot();
  for (let i = 0; i < 2_500; i++) c.add(`r${i}`, { stream: i !== 7 });
  await until(() => a.got.length === 2_499, 10_000);
  await s.hub.repair(sub);
  assert.equal(s.hub.status().repairTruncated, 0);
  assert.deepEqual(s.hub.status().truncated, []);
  assert.equal(await until(() => sigsOf(a).includes('r7')), true);
  await done();
});

test('streaming more than one pass can read, then repairing, sends no duplicates', { timeout: 60_000 }, async () => {
  const { c, s, a, sub, done } = await boot();
  const N = 12_000, missed = new Set([3, 6_000, 11_999]);
  for (let i = 0; i < N; i++) c.add(`r${i}`, { stream: !missed.has(i) });
  assert.equal(await until(() => a.got.length === N - missed.size, 20_000), true);
  await s.hub.repair(sub);
  await s.hub.repair(sub);
  await until(() => a.got.length >= N - 1, 5000);
  const sigs = sigsOf(a);
  assert.equal(new Set(sigs).size, sigs.length, `${sigs.length - new Set(sigs).size} duplicates reached the client`);
  assert.ok(sigs.includes('r6000') && sigs.includes('r11999'), 'missed rows inside the window are replayed');
  assert.ok(sub.seen.size >= N - 1, 'the kept window holds every signature of this run');
  await done();
});

test('the kept window prunes at 60,000 down to the newest 40,000', async () => {
  const { s, sub, done } = await boot();
  for (let i = 0; i < 60_001; i++) s.hub.fresh(sub, `x${i}`);
  assert.equal(sub.seen.size, 40_000);
  assert.equal(sub.seen.has('x20000'), false);
  assert.equal(sub.seen.has('x20001'), true);
  assert.equal(s.hub.fresh(sub, 'x60000'), false, 'the newest stay known');
  await done();
});

// Review 2, R7: each subscription has its own sweep interval.
test('a busy coin\'s interval halves down to 2 s and a quiet one doubles back to sweepMs; the tick uses it', { timeout: 60_000 }, async () => {
  const { c, s, a, sub, done } = await boot();
  assert.equal(sub.interval, 100_000);
  let n = 0;
  const burst = async k => { for (let i = 0; i < k; i++) c.add(`b${n++}`); await until(() => a.got.length === n, 20_000); await s.hub.pass(sub); };
  const seen = [];
  for (let i = 0; i < 6; i++) { await burst(5_100); seen.push(sub.interval); }
  assert.deepEqual(seen, [50_000, 25_000, 12_500, 6_250, 3_125, 2_000], 'more than half of 10,000 rows: halve, floor 2 s');
  assert.deepEqual(s.hub.status().fastSweeps, [{ address: 'HOT', intervalSecs: 2 }]);
  await burst(3_000);
  assert.equal(sub.interval, 2_000, 'between a tenth and a half: unchanged');
  const back = [];
  for (let i = 0; i < 6; i++) { await burst(10); back.push(sub.interval); }
  assert.deepEqual(back, [4_000, 8_000, 16_000, 32_000, 64_000, 100_000], 'under a tenth: double back to sweepMs');
  assert.deepEqual(s.hub.status().fastSweeps, []);
  // The scheduler goes by the subscription's own interval, not the global sweepMs.
  sub.interval = 300;
  sub.lastPass = Date.now();
  const passes = [];
  const real = s.hub.pass.bind(s.hub);
  s.hub.pass = (x, now) => { passes.push(Date.now()); return real(x, now); };
  await sleep(1_500);
  assert.ok(passes.length >= 1, `passed ${passes.length} times in 1.5 s with sweepMs 100 s`);
  await done();
});
