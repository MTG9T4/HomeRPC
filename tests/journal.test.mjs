import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { TradeJournal } from '../src/journal.mjs';
import { start } from '../src/server.mjs';
import { fakeChain, tmp, until, up } from './helpers.mjs';

const { sets, pools } = JSON.parse(readFileSync(new URL('fixtures/journal-mainnet.json', import.meta.url)));
const { frame, body } = sets.multi, slot = body.slot, sig = frame.value.signature;
const mint = body.meta.preTokenBalances[0].mint;
const row = { slot, signature: sig, err: null, transactionIndex: 12, blockTime: body.blockTime };

test('a tracker body supplies index zero through finalization without an index', async t => {
  const f = setup(t);
  f.rows = [{ ...row, transactionIndex: null }];
  f.j.observe(mint, frame);
  f.j.stored(mint, sig, { ...body, transactionIndex: 0 });
  await f.j.tick();
  assert.equal(f.j.page(mint).trades[0].transactionIndex, 0);
});

function setup(t, opts = {}) {
  const dir = tmp(), calls = [], cache = new Map();
  const f = { calls, cache, rows: [row], tip: slot + 12, result: body, statuses: [null], room: true };
  const gateway = {
    cache: { peek: k => cache.get(k) },
    pool: {
      room: () => f.room,
      async call(method, params, options) {
        calls.push({ method, params, options });
        if (method === 'getSlot') return { result: f.tip };
        if (method === 'getTransaction') return { result: f.result };
        if (method === 'getSignatureStatuses') return { result: { context: { slot: f.tip }, value: f.statuses } };
        if (method === 'getMultipleAccounts') return { result: { value: params[0].map(k => pools[k]) } };
        const { before, limit } = params[1];
        if (f.broken) return { error: { code: -1 } };
        const i = before ? f.rows.findIndex(x => x.signature === before) + 1 : 0;
        return { result: f.rows.slice(i, i + limit) };
      },
    },
    async transaction(params, options) {
      calls.push({ method: 'getTransaction', params, options });
      return { result: f.result };
    },
  };
  f.restart = () => {
    f.j?.stop();
    f.j = new TradeJournal({ file: join(dir, 'test.sqlite'), gateway, tickMs: 0, scanMs: 0, ...opts });
    f.j.track(mint, slot);
    return f.j;
  };
  f.restart();
  t.after(() => { f.j.stop(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  return f;
}

test('restart overlaps finalized pages, reconciles missed and failed rows, no speculative bodies', async t => {
  const f = setup(t, { pageSize: 2 });
  let j = f.j;
  j.observe(mint, frame);
  j.observe(mint, frame, 'repair');
  assert.equal(j.status().tracked[0].journalOnly, 1);
  j.stored(mint, sig, body);
  const after = j.page(mint).nextCursor;
  f.rows.unshift({ ...row, slot: slot + 1, signature: 'failed', err: 'failed' });
  await j.tick();
  assert.equal(j.page(mint).coverage.checkedThrough, null);
  f.room = false;
  await j.tick();
  assert.equal(j.status().tracked[0].scanning, true);
  assert.equal(j.page(mint).coverage.checkedThrough, null);
  f.room = true;
  j.active.get(mint).next = 0;
  await j.tick();
  assert.equal(j.page(mint).coverage.checkedThrough, slot + 8);
  assert.equal(j.page(mint).trades[0].transactionIndex, 12);
  assert.equal(j.status().tracked[0].both, 1);
  assert.equal(j.status().tracked[0].bodiesNeeded, 0);
  assert.equal(f.calls.filter(c => c.method === 'getTransaction').length, 0);
  j = f.restart();
  j.observe(mint, frame);
  f.tip += 10;
  f.rows.unshift({ ...row, slot: slot + 4, signature: 'missed' });
  f.result = { ...body, slot: slot + 4, transaction: { ...body.transaction, signatures: ['missed'] } };
  await j.tick();
  await j.tick();
  const p = j.page(mint, { after });
  assert.deepEqual(p.trades.map(r => r.signature), ['missed', 'missed']);
  assert.equal(p.coverage.holes.length, 0);
  const stats = j.status().tracked[0];
  assert.equal(stats.holesFilled, 1);
  assert.equal(stats.bodyRequests, 1);
  assert.equal(stats.trades, 4);
  for (const { method, options, params } of f.calls) {
    assert.equal(options.priority, 'background');
    assert.equal(options.maxWaitMs, 0);
    if (method !== 'getTransaction') assert.equal(options.historyOnly, true);
    if (params[1]) assert.equal(params[1].commitment, 'finalized');
  }
});

test('unknown, unavailable, wrong-slot and truncated evidence cannot silently complete coverage', async t => {
  const f = setup(t), j = f.j;
  j.observe(mint, { ...frame, value: { ...frame.value, logs: ['Log truncated'] } });
  f.room = false;
  await j.tick();
  assert.equal(f.calls.length, 0);
  assert.equal(j.page(mint).coverage.checkedThrough, null);
  f.room = true;
  f.broken = true;
  await assert.rejects(j.scan(j.active.get(mint)));
  assert.equal(j.page(mint).coverage.checkedThrough, null);
  f.broken = false;
  await j.scan(j.active.get(mint));
  for (const bad of [null, { ...body, slot: slot - 1 }, { ...body, meta: { err: null, logMessages: ['Log truncated'] } }]) {
    f.result = bad;
    j.store.q('UPDATE evidence SET retry=0').run();
    await j.fill(j.active.get(mint));
    assert.equal(j.status().tracked[0].holesOpen, 1);
    assert.ok(j.page(mint).coverage.intervals.every(([a, b]) => slot < a || slot > b));
  }
  f.cache.set(sig, body);
  j.store.q('UPDATE evidence SET retry=0').run();
  await j.fill(j.active.get(mint));
  const stats = j.status().tracked[0];
  assert.equal(stats.holesOpen, 0);
  assert.equal(stats.bodiesNeeded, 1);
  assert.equal(stats.bodyRequests, 3);
  assert.equal(stats.trades, 2);
});

test('missing signatures require a successful status check, removal survives stale re-delivery', async t => {
  const f = setup(t), j = f.j;
  j.observe(mint, frame);
  const after = j.page(mint).nextCursor;
  f.rows = [];
  f.statuses = [];
  await j.tick();
  assert.equal(j.status().tracked[0].holesOpen, 1);
  assert.equal(j.status().tracked[0].trades, 2);
  f.statuses = [null];
  await j.tick();
  j.observe(mint, frame);
  assert.deepEqual(j.page(mint, { after }).trades.map(x => x.op), ['remove', 'remove']);
  assert.equal(j.status().tracked[0].removed, 1);
  assert.equal(j.status().tracked[0].trades, 0);
});

test('a signature that landed on another slot cannot reuse stale logs or the old cached body', async t => {
  const f = setup(t), j = f.j;
  j.observe(mint, frame);
  f.rows = [{ ...row, slot: slot + 1 }];
  f.cache.set(sig, body);
  await j.tick();
  assert.equal(j.status().tracked[0].trades, 0);
  assert.equal(j.status().tracked[0].holesOpen, 1);
  assert.equal(j.status().tracked[0].bodyRequests, 1);
  f.result = { ...body, slot: slot + 1 };
  j.store.q('UPDATE evidence SET retry=0').run();
  await j.fill(j.active.get(mint));
  assert.equal(j.page(mint).trades[0].slot, slot + 1);
  assert.equal(j.status().tracked[0].holesOpen, 0);
  assert.equal(f.calls.at(-1).options.historyOnly, true);
});

test('a late repair fills a finalized hole without another body or commitment downgrade', async t => {
  const f = setup(t), j = f.j;
  await j.scan(j.active.get(mint));
  assert.equal(j.status().tracked[0].holesOpen, 1);
  j.observe(mint, frame, 'repair');
  assert.equal(j.page(mint).trades[0].commitment, 'finalized');
  assert.equal(j.status().tracked[0].holesOpen, 0);
  assert.equal(j.status().tracked[0].bodiesNeeded, 0);
});

test('storage failures are isolated from tracking and fail local reads explicitly', () => {
  const j = new TradeJournal({ file: join(import.meta.dirname, 'fixtures'), gateway: {} });
  try {
    j.track(mint, slot);
    j.observe(mint, frame);
    assert.ok(j.status().error);
    assert.throws(() => j.page(mint), { code: -32000 });
  } finally { j.stop(); }
});

test('joining a shared subscription starts at the fresh heartbeat, not the first client ack', async t => {
  const dir = tmp(), c = await fakeChain();
  const s = await start({ port: 0, dataDir: dir, upstreams: [up('fake', c.rpc.url)], wsUrl: c.url,
    journalOptions: { tickMs: 0 }, hubOptions: { tickMs: 60_000 } });
  t.after(async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  const id = await s.hub.subscribe({ send() {} }, 'logsSubscribe', [{ mentions: [mint] }, { commitment: 'confirmed' }]);
  assert.ok(await until(() => s.hub.light.beatId !== null), 'the heartbeat is subscribed before the slot is sent');
  c.slot(slot);
  assert.ok(await until(() => s.hub.currentSlot(id) === slot));
  await s.tracker.track(mint);
  assert.equal(s.journal.page(mint).coverage.start, slot - 16);
  assert.equal(c.wsLog.filter(m => m === 'logsSubscribe').length, 1);
  assert.ok(await until(() => s.tracker.status()[0].warmup.done));
});

test('PumpSwap pool lookup resolves a repair without any journal body request', async t => {
  const f = setup(t), j = f.j, x = sets.abuy, m = x.body.meta.preTokenBalances[0].mint;
  j.untrack(mint);
  j.track(m, x.body.slot);
  j.observe(m, x.frame, 'repair');
  assert.equal(j.page(m).coverage.holes[0].reason, 'pool');
  await j.fill(j.active.get(m));
  assert.equal(j.page(m).trades[0].baseAmount, '3073018857');
  assert.equal(j.store.row(m, x.frame.value.signature).source, 'repair');
  assert.deepEqual(f.calls.map(c => c.method), ['getMultipleAccounts']);
});

test('local journal sees shared live and repaired frames, tracker still fetches, remote read refused', async t => {
  const dir = tmp(), c = await fakeChain({ autoSlot: false });
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ token: 'offline' + '-test' }));
  const s = await start({ port: 0, dataDir: dir, upstreams: [up('fake', c.rpc.url)], wsUrl: c.url,
    journalOptions: { tickMs: 0 }, hubOptions: { tickMs: 60_000 } });
  t.after(async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  const url = 'http://127.0.0.1:' + s.port;
  const post = (params, remote = false) => fetch(url + (remote ? '/t/offline-test' : '/'), {
    method: 'POST', headers: remote ? { 'cf-ray': 'offline' } : {},
    body: JSON.stringify({ id: 1, method: 'homerpcJournal', params }),
  }).then(r => r.json());
  await s.tracker.track(mint);
  assert.ok(await until(() => s.tracker.status()[0].warmup.done));
  const sub = [...s.hub.subs.values()][0];
  const original = s.gateway.transaction.bind(s.gateway);
  s.gateway.transaction = async ([k]) => k === sig ? { result: body } : original([k]);
  await s.hub.recover(sub, sig, slot);
  assert.ok(await until(() => s.tracker.status()[0].stored === 1));
  assert.equal(s.journal.store.row(mint, sig).source, 'repair');
  const p = (await post([mint])).result;
  assert.equal(p.trades.length, 2);
  assert.equal((await post([mint, { after: p.nextCursor }])).result.trades.length, 0);
  assert.equal((await post([mint], true)).error.code, -32601);
  assert.equal((await post([mint, { limit: 0 }])).error.code, -32602);
  c.add('live');
  assert.ok(await until(() => s.tracker.status()[0].stored === 2));
  assert.equal(s.journal.store.row(mint, 'live').source, 'live');
  assert.equal(c.wsLog.filter(x => x === 'logsSubscribe').length, 1);
  const status = await fetch(url + '/status').then(r => r.json());
  assert.equal(status.journal.tracked[0].both, 1);
  assert.equal(status.journal.tracked[0].trackerOnly, 1);
  s.tracker.untrack(mint);
  assert.equal(s.journal.active.size, 0);
  assert.equal((await post([mint])).result.trades.length, 2);
});

test('trades-only survives restart, avoids eager reads, preserves normal on-demand reads and shared sweeps', async t => {
  const dir = tmp(), c = await fakeChain({ autoSlot: false });
  const boot = () => start({ port: 0, dataDir: dir, upstreams: [up('fake', c.rpc.url)], wsUrl: c.url,
    journalOptions: { tickMs: 0 }, hubOptions: { tickMs: 60_000 } });
  let s = await boot();
  t.after(async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20 }); });
  const call = (method, params) => fetch('http://127.0.0.1:' + s.port, {
    method: 'POST', body: JSON.stringify({ id: 3, method, params }),
  }).then(r => r.json());
  assert.equal((await call('homerpcTrack', [mint, { trades: true }])).result.trades, true);
  const state = s.tracker.list.get(mint);
  for (let i = 0; i < 30; i++) state.client.send({ params: { result: { ...frame, value: { ...frame.value, signature: 'sig' + i } } } });
  assert.equal(state.workers, 0);
  assert.equal(s.hub.status().unbaselined, 0);
  const first = (await call('homerpcTrades', [mint])).result;
  assert.equal(first.trades.length, 60);
  assert.equal(first.finalizedThrough, null);
  assert.equal(c.rpc.calls.length, 0);
  await s.stop();
  s = await boot();
  assert.ok(await until(() => s.tracker.status()[0]?.subscribed));
  assert.equal(s.tracker.status()[0].trades, true);
  assert.equal((await call('homerpcTrades', [mint, { after: first.nextCursor }])).result.trades.length, 0);
  assert.equal(c.rpc.calls.length, 0);
  assert.equal((await call('getTransaction', ['unknown'])).result, null);
  assert.deepEqual(c.rpc.calls, ['getTransaction']);
  await s.hub.subscribe({ send() {} }, 'logsSubscribe', [{ mentions: [mint] }, { commitment: 'confirmed' }]);
  assert.equal(s.hub.status().unbaselined, 1);
  await assert.rejects(s.tracker.track(mint), { code: -32602 });
  s.tracker.untrack(mint);
  await s.tracker.track(mint);
  const plain = s.tracker.list.get(mint);
  for (let i = 0; i < 30; i++) c.add('plain' + i);
  assert.ok(await until(() => plain.stats.stored === 30, 8000));
  assert.equal(c.rpc.calls.filter(m => m === 'getTransaction').length, 31);
});

test('follow watermark moves without new events and waits for removals and unread pages', async t => {
  const f = setup(t), j = f.j;
  j.track(mint, slot, true);
  j.observe(mint, frame);
  const after = j.follow(mint).nextCursor;
  await j.tick();
  const p = j.follow(mint, { after });
  assert.deepEqual(p.trades, []);
  assert.equal(p.finalizedThrough, f.tip - 4);
  assert.equal(j.follow(mint, { limit: 1 }).finalizedThrough, null);
  j.observe(mint, { ...frame, context: { slot: f.tip }, value: { ...frame.value, signature: 'fork' } });
  const cursor = j.follow(mint).nextCursor;
  f.tip += 10;
  await j.tick();
  assert.deepEqual(j.follow(mint, { after: cursor }).trades.map(r => r.op), ['remove', 'remove']);
  assert.throws(() => j.follow(mint, { after: 'expired' }), { code: -32602 });
});

test('trades-only takes oldest due slot first even after a busy pass, then drains cached bodies', async t => {
  const f = setup(t), j = f.j;
  j.track(mint, slot, true);
  f.rows = [2,1,0].map(i => ({ ...row, slot: slot + i, signature: 'sig' + i }));
  await j.scan(j.active.get(mint));
  f.room = false;
  await j.tick();
  assert.equal(j.oldestTradeRepair().r.sig, 'sig0');
  f.room = true;
  f.result = null;
  await j.tick();
  assert.equal(f.calls.find(c => c.method === 'getTransaction').params[0], 'sig0');
  for (const r of f.rows) f.cache.set(r.signature, { ...body, slot: r.slot, transaction: { ...body.transaction, signatures: [r.signature] } });
  j.store.q('UPDATE evidence SET retry=0').run();
  await j.tick();
  assert.equal(j.status().tracked[0].holesOpen, 0);
  assert.equal(f.calls.filter(c => c.method === 'getTransaction').length, 1);
});
