// Item 4: pool priority and paced history sweeps.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { Pool, BusyError } from '../src/pool.mjs';
import { start } from '../src/server.mjs';
import { fakeRpc, fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

const limited = (url, o = {}) => ({ name: 'a', url, rps: 100, methodRps: 1, burst: 3, history: true, ...o });

test('a background call leaves 2 tokens in the method bucket; live and normal take the last ones', async () => {
  const a = await fakeRpc(() => ({ result: 1 }));
  const p = new Pool([limited(a.url)], { maxWaitMs: 50 });
  assert.deepEqual(await p.call('getSlot', [], { priority: 'background' }), { result: 1 }, '3 tokens: one may go');
  await assert.rejects(p.call('getSlot', [], { priority: 'background', maxWaitMs: 50 }), BusyError, '2 left: background waits');
  assert.deepEqual(await p.call('getSlot', []), { result: 1 });
  assert.deepEqual(await p.call('getSlot', [], { priority: 'live' }), { result: 1 });
  assert.equal(a.calls.length, 3);
  assert.equal(p.busy, 1);
  a.close();
});

test('the reserve also applies to the upstream total bucket', async () => {
  const a = await fakeRpc(() => ({ result: 1 }));
  const p = new Pool([limited(a.url, { rps: 1, methodRps: 100, burst: 3 })], { maxWaitMs: 50 });
  await p.call('getSlot', [], { priority: 'background' });
  await assert.rejects(p.call('getBalance', ['x'], { priority: 'background' }), BusyError, 'another method, same upstream');
  assert.deepEqual(await p.call('getBalance', ['x']), { result: 1 });
  a.close();
});

test('over 2,000 waiting callers a new call fails at once, and status shows the queue', async () => {
  const a = await fakeRpc(() => ({ result: 1 }));
  const p = new Pool([limited(a.url, { methodRps: 0.001, burst: 1 })], { maxWaitMs: 5_000 });
  await p.call('getSlot', []);   // the only token
  const queued = Array.from({ length: 2000 }, () => p.call('getSlot', []).catch(e => e));
  await until(() => p.waiting === 2000, 2000);
  assert.equal(p.waiting, 2000);
  const t = Date.now();
  await assert.rejects(p.call('getSlot', []), BusyError);
  assert.ok(Date.now() - t < 50, 'refused without waiting');
  p.maxWaitMs = 0;
  for (const u of p.upstreams) u.coolUntil.set('*', Date.now() + 60_000);
  await Promise.all(queued);
  assert.equal(p.waiting, 0);
  a.close();
});

// A fake chain that records each history call's params and priority.
async function boot(hubOptions) {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, ...hubOptions } });
  const log = [];
  const sig = s.gateway.signatures.bind(s.gateway), tx = s.gateway.transaction.bind(s.gateway);
  s.gateway.signatures = (addr, opts, call) => { log.push({ at: Date.now(), addr, opts, priority: call?.priority }); return sig(addr, opts, call); };
  s.gateway.transaction = (params, call) => { log.push({ at: Date.now(), tx: params[0], priority: call?.priority }); return tx(params, call); };
  return { c, s, log, done: async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}

test('baselines start at 2 per tick, routine passes at 1, oldest first, background and confirmed', async () => {
  const { s, log, done } = await boot({ tickMs: 200, sweepMs: 400 });
  const a = await connect(s.port);
  await Promise.all(Array.from({ length: 6 }, (_, i) => a.send(i + 1, 'logsSubscribe', [{ mentions: [`C${i}`] }, {}])));
  assert.equal(s.hub.status().unbaselined, 6);
  await until(() => s.hub.status().unbaselined === 0, 3000);
  // The first history call per address is its baseline (since review 2 R3 it reads a full page, anchored at the ack).
  const firsts = log.filter((x, i) => log.findIndex(y => y.addr === x.addr) === i);
  assert.equal(firsts.length, 6);
  assert.deepEqual(firsts.map(x => x.addr), ['C0', 'C1', 'C2', 'C3', 'C4', 'C5'], 'in subscription order');
  const ticks = new Map();
  for (const x of firsts) { const k = Math.round((x.at - firsts[0].at) / 200); ticks.set(k, (ticks.get(k) || 0) + 1); }
  assert.ok([...ticks.values()].every(n => n <= 2), `at most 2 per tick: ${[...ticks.values()]}`);
  assert.ok(log.every(x => x.priority === 'background' && x.opts.commitment === 'confirmed'));
  log.length = 0;
  await sleep(1200);
  const routine = log.filter(x => x.opts);   // every history call after the baselines is a pass
  assert.ok(routine.length >= 3, `routine passes ran: ${routine.length}`);
  for (let i = 1; i < routine.length; i++) assert.ok(routine[i].at - routine[i - 1].at >= 150, 'one routine pass per tick');
  const st = s.hub.status();
  assert.equal(st.sweepCycleSecs, 6, '6 subscriptions at 1 a second, above the 0.4 s floor');
  assert.equal(typeof st.sweepBacklog, 'number');
  a.ws.close(); await done();
});

test('after a reconnect a subscription is dirty, repaired at once, and checked again settleMs + 1 s later', async () => {
  const { c, s, log, done } = await boot({ tickMs: 100, settleMs: 300 });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  log.length = 0;
  c.cut();
  c.add('gap', { stream: false });
  await until(() => sub.dirty, 3000);
  await until(() => a.got.length === 1, 3000);
  assert.equal(a.got[0].params.result.value.signature, 'gap');
  const first = log.find(x => x.opts).at;
  await until(() => log.filter(x => x.opts).length >= 2, 3000);
  const second = log.filter(x => x.opts)[1].at;
  assert.ok(second - first >= 1300 - 150 && second - first < 2000, `second pass ${second - first} ms later`);
  assert.equal(sub.dirty, false);
  assert.ok(log.filter(x => x.tx).every(x => x.priority === 'live'), 'recovering a row is live priority');
  a.ws.close(); await done();
});

test('a busy pass leaves a dirty subscription urgent for the next tick', async () => {
  const { c, s, done } = await boot({ tickMs: 100 });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  const real = s.gateway.signatures;
  let fails = 2;
  s.gateway.signatures = (...x) => { if (fails-- > 0) throw new Error('busy'); return real(...x); };
  c.cut();
  c.add('gap', { stream: false });
  assert.equal(await until(() => a.got.length === 1, 3000), true);
  assert.equal(s.hub.repairFailures, 2);
  a.ws.close(); await done();
});
