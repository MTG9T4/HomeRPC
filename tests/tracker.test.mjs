// Upgrades item 2c: tracked addresses. Unit tests drive the Tracker with a fake hub and gateway; the rest run a real
// gateway against the fake chain.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { readFileSync, writeFileSync, existsSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { Tracker, TRACK_CFG } from '../src/tracker.mjs';
import { start } from '../src/server.mjs';
import { fakeChain, up, tmp, until, sleep, logsLive } from './helpers.mjs';

const ROOT = join(import.meta.dirname, '..');
const COIN = 'Coin1111111111111111111111111111111111pump';
const coin = n => `Coin${String(n).padStart(4, '1').replace(/0/g, '1')}111111111111111111111111111111pump`;

// A hub that hands out ids and records drops; a gateway whose getTransaction waits until released.
function fakes({ rows = [], held = new Set(), answer = sig => ({ result: { slot: 1, sig } }) } = {}) {
  const subs = new Map(), dropped = [], fetched = [];
  let nextId = 1, release, gate = new Promise(r => { release = r; });
  const hub = {
    open(client, method, params) { const id = nextId++; subs.set(id, { client, method, params }); return { id, ready: Promise.resolve(id) }; },
    drop(id) { dropped.push(id); return subs.delete(id); },
  };
  const gateway = {
    signatures: async () => rows,
    cache: { peek: sig => (held.has(sig) ? {} : null) },
    transaction: async ([sig, cfg]) => { fetched.push({ sig, cfg }); await gate; return answer(sig); },
  };
  const notify = (address, sig, err = null) => {
    for (const s of subs.values()) if (s.params[0].mentions[0] === address) s.client.send({ jsonrpc: '2.0', method: 'logsNotification', params: { subscription: 1, result: { context: { slot: 1 }, value: { signature: sig, err, logs: [] } } } });
  };
  return { hub, gateway, subs, dropped, fetched, notify, open: () => release(), hold: () => { gate = new Promise(r => { release = r; }); } };
}
test('a subscription that fails on resume keeps its place and file entry, and is retried until it works', async () => {
  const f = fakes(), dir = tmp(), file = join(dir, 'tracked.json');
  f.open();
  const until1 = Date.now() + 3_600_000, other = coin(2);
  writeFileSync(file, JSON.stringify({ tracked: [{ address: COIN, until: until1 }, { address: other, until: until1 }] }));
  let refusals = 3;
  const open = f.hub.open.bind(f.hub);
  f.hub.open = (client, method, params) => {
    const o = open(client, method, params);
    if (params[0].mentions[0] === COIN && refusals-- > 0) return { id: o.id, ready: Promise.reject({ code: -32000, message: 'homerpc: upstream did not answer logsSubscribe within 15 s' }) };
    return o;
  };
  const lines = [];
  const tr = new Tracker({ hub: f.hub, gateway: f.gateway, file, resubscribeMs: 20, log: t => lines.push(t) });
  await Promise.all(tr.resume());
  const t = tr.list.get(COIN);
  assert.ok(t, 'still in the list');
  assert.equal(t.subscribed, false);
  assert.equal(tr.status().find(x => x.address === COIN).until, new Date(until1).toISOString());
  assert.deepEqual(JSON.parse(readFileSync(file, 'utf8')).tracked.map(x => x.address).sort(), [COIN, other].sort(), 'still in tracked.json');
  assert.equal(await until(() => t.subscribed, 3000), true);
  assert.equal(t.resubscribes, 3, 'retried after 20, 40 and 80 ms');
  assert.ok(lines.some(l => /subscribed after 3 retries/.test(l)));
  // An address untracked while it waits for a retry stops retrying.
  refusals = 100;
  tr.untrack(COIN);
  await tr.track(COIN, { until: until1, retry: true });
  const u = tr.list.get(COIN);
  tr.untrack(COIN);
  const opens = f.subs.size;
  await sleep(150);
  assert.equal(u.resubscribes, 0);
  assert.equal(f.subs.size, opens, 'no further subscribe');
  tr.stop();
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

const rowsOf = (n, prefix = 'w') => Array.from({ length: n }, (_, i) => ({ signature: `${prefix}${n - i}`, slot: n - i, err: null })); // newest first

test('warm-up: the newest rows oldest first, skipping failed and held ones, behind live rows', async () => {
  const rows = rowsOf(6);
  rows[1].err = { x: 1 };   // w5 failed
  const f = fakes({ rows, held: new Set(['w2']) });
  const tr = new Tracker({ hub: f.hub, gateway: f.gateway, retryMs: 10 });
  await tr.track(COIN, { hours: 1 });
  const t = tr.list.get(COIN);
  await until(() => t.warmup.done);
  f.notify(COIN, 'live1'); f.notify(COIN, 'w3'); f.notify(COIN, 'bad', { x: 1 }); f.notify(COIN, 'live2');
  f.open();
  await until(() => t.stats.stored === 6);
  // w1 and w3 were taken by the two workers before any live row arrived; after them live rows go first.
  assert.deepEqual(f.fetched.map(x => x.sig), ['w1', 'w3', 'live1', 'live2', 'w4', 'w6']);
  assert.ok(f.fetched.every(x => x.cfg === TRACK_CFG));
  assert.deepEqual(TRACK_CFG, { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' });
  const st = tr.status()[0];
  assert.deepEqual(st.warmup, { rows: 6, queued: 4, held: 1, done: true, error: null });
  assert.deepEqual([st.seen, st.stored, st.waiting, st.dropped, st.failed], [4, 6, 0, 0, 0]);
  tr.stop();
});

test('the queue holds at most 2,000 per address and drops the oldest', async () => {
  const f = fakes({ rows: rowsOf(1000) });
  const tr = new Tracker({ hub: f.hub, gateway: f.gateway });
  await tr.track(COIN);
  const t = tr.list.get(COIN);
  await until(() => t.warmup.done);
  for (let i = 0; i < 1500; i++) f.notify(COIN, `l${i}`);
  const st = tr.status()[0];
  assert.equal(st.waiting, 2000);
  assert.equal(st.dropped, 498, 'two warm rows are in flight, 498 more warm rows went');
  assert.equal(t.warm[0], 'w501', 'w1 and w2 in flight, w3 to w500 dropped: the oldest went first');
  assert.equal(t.live.length, 1500);
  tr.stop(); f.open();
});

test('a null answer is tried again four times, then counted as failed', async () => {
  const f = fakes({ answer: () => ({ result: null }) });
  f.open();
  const tr = new Tracker({ hub: f.hub, gateway: f.gateway, retryMs: 10 });
  await tr.track(COIN);
  f.notify(COIN, 'late');
  await until(() => tr.status()[0].failed === 1);
  assert.equal(f.fetched.length, 5);
  tr.stop();
});

test('at most five addresses; tracking one again moves its end; untrack and expiry drop the subscription', async () => {
  const f = fakes();
  f.open();
  const tr = new Tracker({ hub: f.hub, gateway: f.gateway });
  for (let i = 1; i <= 5; i++) await tr.track(coin(i), { hours: 1 });
  await assert.rejects(tr.track(coin(6)), e => e.code === -32602 && /at most 5 tracked addresses/.test(e.message));
  const again = await tr.track(coin(1), { hours: 3 });
  assert.equal(again.hoursLeft, 3);
  await assert.rejects(tr.track('not-an-address'), e => e.code === -32602);
  await assert.rejects(tr.track(coin(7), { hours: 0 }), e => /hours must be/.test(e.message));
  assert.equal(tr.untrack(coin(2)), true);
  assert.equal(tr.untrack(coin(2)), false);
  assert.deepEqual(f.dropped, [2]);
  await tr.track(coin(6), { until: Date.now() + 100 });
  assert.equal(await until(() => !tr.list.has(coin(6)), 3000), true, 'expired');
  assert.equal(tr.expired, 1);
  assert.equal(f.subs.size, 4);
  tr.stop();
});

async function boot(dir = tmp(), c = null) {
  c = c || await fakeChain();
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: 'rpc.example.com', token: 't'.repeat(43) }));
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 }, trackerOptions: { retryMs: 50 } });
  const post = (method, params, tunnel = false) => new Promise(resolve => {
    const headers = tunnel ? { host: 'rpc.example.com', 'cf-ray': 'x', 'content-type': 'application/json' } : { host: '127.0.0.1', 'content-type': 'application/json' };
    const req = http.request({ host: '127.0.0.1', port: s.port, path: tunnel ? `/t/${'t'.repeat(43)}` : '/', method: 'POST', headers }, res => {
      let b = ''; res.on('data', x => { b += x; }); res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(b) }));
    });
    req.end(JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }));
  });
  return { c, s, dir, post, gtx: () => c.rpc.bodies.filter(b => b.method === 'getTransaction') };
}

test('a tracked coin\'s transactions are fetched as they land, so a site\'s backfill costs no upstream getTransaction', async () => {
  const { c, s, dir, post, gtx } = await boot();
  const r = await post('homerpcTrack', [COIN, { hours: 2 }]);
  assert.equal(r.body.result.address, COIN);
  assert.equal(r.body.result.hoursLeft, 2);
  await until(() => s.tracker.list.get(COIN)?.warmup.done);
  const N = 25, sigs = [];
  for (let i = 0; i < N; i++) sigs.push(c.add(`t${i}`, { err: i % 5 === 4 ? { x: 1 } : null }).signature);
  const ok = sigs.filter((_, i) => i % 5 !== 4);
  assert.equal(await until(() => s.tracker.status()[0].stored === ok.length, 8000), true);
  assert.deepEqual(gtx().map(b => b.params[0]).sort(), [...ok].sort(), 'each fetched once, failed rows never');
  assert.deepEqual(gtx()[0].params[1], TRACK_CFG);
  const before = gtx().length;
  // The site's backfill: signature pages with until, then one getTransaction per row without err.
  const page = (await post('getSignaturesForAddress', [COIN, { until: undefined, limit: 100, commitment: 'confirmed' }])).body.result;
  assert.equal(page.length, N);
  for (const row of page.filter(x => !x.err)) {
    const tx = await post('getTransaction', [row.signature, { maxSupportedTransactionVersion: 1, commitment: 'confirmed' }]);
    assert.equal(tx.body.result.meta.logMessages[0], `log ${row.signature}`);
  }
  assert.equal(gtx().length - before, 0, 'zero upstream getTransaction for the backfill');
  const st = (await (await fetch(`http://127.0.0.1:${s.port}/status`)).json()).tracked[0];
  assert.deepEqual([st.address, st.seen, st.stored, st.waiting, st.dropped], [COIN, N, ok.length, 0, 0]);
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('untrack leaves no subscription in the hub; a client on the same coin keeps its own', async () => {
  const { c, s, dir, post } = await boot();
  await post('homerpcTrack', [COIN]);
  assert.equal(s.hub.subs.size, 1);
  assert.equal(await until(() => logsLive(c) === 1), true);
  assert.equal((await post('homerpcUntrack', [COIN])).body.result, true);
  assert.equal(s.hub.subs.size, 0);
  assert.equal(await until(() => logsLive(c) === 0, 3000), true, 'unsubscribed upstream');
  assert.equal((await post('homerpcUntrack', [COIN])).body.result, false);
  assert.deepEqual((await post('homerpcTracked', [])).body.result, []);
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('the list survives a stop and start with the time it had left', async () => {
  const dir = tmp(), c = await fakeChain();
  let b = await boot(dir, c);
  await b.post('homerpcTrack', [COIN, { hours: 2 }]);
  await b.s.stop();
  const saved = JSON.parse(readFileSync(join(dir, 'tracked.json'), 'utf8'));
  assert.equal(saved.tracked[0].address, COIN);
  b = await boot(dir, c);
  const listed = (await b.post('homerpcTracked', [])).body.result;
  assert.equal(listed.length, 1);
  assert.equal(listed[0].address, COIN);
  assert.ok(listed[0].hoursLeft > 1.9 && listed[0].hoursLeft <= 2);
  assert.equal(await until(() => b.s.hub.subs.size === 1 && [...b.s.hub.subs.values()][0].acked, 3000), true, 'subscribed again');
  await b.s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('tunnel callers cannot track, untrack or list', async () => {
  const { c, s, dir, post } = await boot();
  for (const [m, p] of [['homerpcTrack', [COIN]], ['homerpcUntrack', [COIN]], ['homerpcTracked', []]]) {
    const r = await post(m, p, true);
    assert.deepEqual(r.body.error, { code: -32601, message: `homerpc: ${m} is for local callers only` });
  }
  assert.equal(s.hub.subs.size, 0);
  assert.equal(existsSync(join(dir, 'tracked.json')), false);
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

const cli = (args, env) => new Promise(resolve => {
  const p = spawn(process.execPath, [join(ROOT, 'homerpc.mjs'), ...args], { env: { ...process.env, ...env } });
  let stdout = '', stderr = '';
  p.stdout.on('data', d => { stdout += d; }); p.stderr.on('data', d => { stderr += d; });
  p.on('close', status => resolve({ status, stdout, stderr }));
});

test('CLI track and untrack: one line each, exit 1 with one line when off', { timeout: 60_000 }, async () => {
  const { c, s, dir } = await boot();
  const env = { HOMERPC_DATA: dir, HOMERPC_PORT: String(s.port) };
  const t = await cli(['track', COIN, '2'], env);
  assert.equal(t.status, 0, t.stderr);
  assert.match(t.stdout, new RegExp(`^tracking ${COIN} until \\d{4}-\\d\\d-\\d\\dT[\\d:.]+Z \\(2 h left\\)\\n$`));
  const u = await cli(['untrack', COIN], env);
  assert.equal(u.status, 0);
  assert.equal(u.stdout, `untracked ${COIN}\n`);
  const again = await cli(['untrack', COIN], env);
  assert.equal(again.status, 1);
  assert.equal(again.stderr, `homerpc untrack: ${COIN} is not tracked\n`);
  await s.stop(); c.close();
  const free = await new Promise(r => { const x = net.createServer().listen(0, '127.0.0.1', () => { const { port } = x.address(); x.close(() => r(port)); }); });
  const off = await cli(['track', COIN], { HOMERPC_DATA: dir, HOMERPC_PORT: String(free) });
  assert.equal(off.status, 1);
  assert.equal(off.stdout, '');
  assert.equal(off.stderr, `homerpc track: homerpc is off on port ${free}\n`);
  await sleep(10);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
