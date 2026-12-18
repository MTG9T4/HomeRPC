// Round 2, R2-1: an upstream with windowSecs keeps a log per method and follows the limits the endpoint states.
// The clock is injected; only the pool's own short polling sleeps are real.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { Pool, BusyError, RateWindow } from '../src/pool.mjs';
import { validateConfig } from '../src/upstreams.mjs';
import { sleep, until } from './helpers.mjs';

// handler(m, n) -> { result?, error?, status?, headers? }; n counts calls per method from 1.
async function limitedRpc(handler = () => ({})) {
  const calls = [], counts = {};
  const srv = http.createServer((req, res) => {
    let b = '';
    req.on('data', c => { b += c; });
    req.on('end', () => {
      const m = JSON.parse(b);
      calls.push(m.method);
      counts[m.method] = (counts[m.method] || 0) + 1;
      const out = handler(m, counts[m.method]) || {};
      res.writeHead(out.status || 200, { 'content-type': 'application/json', ...(out.headers || {}) });
      res.end(JSON.stringify(out.error ? { jsonrpc: '2.0', id: m.id, error: out.error } : { jsonrpc: '2.0', id: m.id, result: out.result ?? 1 }));
    });
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${srv.address().port}`, calls, close: () => srv.close() };
}
const windowed = (url, o = {}) => ({ name: 'sol', url, rps: 1000, burst: 1000, windowSecs: 10, methodMax: 10, history: true, ...o });
const clock = () => { const c = { t: 1_800_000_000_000 }; c.now = () => c.t; return c; };
const limits = (p, m) => p.status()[0].limits[m];

test('a burst of 9 goes; the 10th waits about a window, until the burst weighs 8.5 or less for every alignment', async () => {
  const a = await limitedRpc(), c = clock();
  const p = new Pool([windowed(a.url)], { now: c.now });
  for (let i = 0; i < 9; i++) assert.deepEqual(await p.call('getTransaction', [`s${i}`]), { result: 1 });
  let done = false;
  const tenth = p.call('getTransaction', ['s9']).then(r => { done = true; return r; });
  await sleep(150);
  assert.equal(done, false);
  assert.equal(a.calls.length, 9, 'the 10th never left: 9 + 1 > 10 - 0.5');
  c.t += 10_000;
  await sleep(100);
  assert.equal(done, false, 'a window starting at the burst still holds all 9');
  c.t += 500;   // 9 x (1 - 0.05) = 8.55
  await sleep(100);
  assert.equal(done, false);
  c.t += 100;   // 9 x (1 - 0.06) = 8.46
  assert.deepEqual(await tenth, { result: 1 });
  assert.equal(a.calls.length, 10);
  assert.deepEqual(limits(p, 'getTransaction'), { max: 10, used: 9.5 });
  c.t += 20_000;
  assert.deepEqual(limits(p, 'getTransaction'), { max: 10, used: 0 }, 'nothing weighs after two windows');
  assert.equal(p.waiting, 0);
  a.close();
});

// The endpoint as probed: fixed windows from an alignment we do not know, `prev x (1 - elapsed part) + cur`, refused
// calls counted. Returns true when it accepts the call.
function endpoint(max, W, phase) {
  const s = { at: null, cur: 0, prev: 0, refused: 0, ok: 0 };
  return Object.assign(s, {
    call(t) {
      const idx = Math.floor((t - phase) / W), f = (t - phase - idx * W) / W;
      if (s.at !== idx) { s.prev = s.at === idx - 1 ? s.cur : 0; s.cur = 0; s.at = idx; }
      const accept = s.prev * (1 - f) + s.cur + 1 <= max;
      s.cur++;
      if (accept) s.ok++; else s.refused++;
      return accept;
    },
  });
}

test('steady sending with max 10 runs near 0.86 a second', () => {
  const c = clock(), w = new RateWindow(10, 10_000, c.now), sent = [];
  for (let i = 0; i < 300_000; i += 10) { if (w.ready()) { w.spend(); sent.push(c.t); } c.t += 10; }
  const after = sent.filter(t => t - sent[0] >= 60_000);
  const rate = (after.length - 1) / ((after.at(-1) - after[0]) / 1000);
  assert.ok(rate > 0.8 && rate < 0.95, `steady ${rate.toFixed(3)} a second`);
});

test('a simulated endpoint with a random alignment never refuses: mixed bursts and steady load, method and total limits', () => {
  let seed = 12345;
  const rand = () => { seed = (seed * 1103515245 + 12345) % 2147483648; return seed / 2147483648; };
  for (let run = 0; run < 20; run++) {
    const c = clock(), W = 10_000;
    const methods = { getTransaction: 10, getBalance: 150, getSlot: 150 };
    const total = new RateWindow(40, W, c.now), win = {}, ep = {};
    const epTotal = endpoint(40, W, rand() * W);
    for (const [m, max] of Object.entries(methods)) { win[m] = new RateWindow(max, W, c.now); ep[m] = endpoint(max, W, rand() * W); }
    const queue = [];
    for (let t = 0; t < 5 * 60_000; t += 10) {   // five simulated minutes
      if (rand() < 0.002) for (let k = 0; k < 5 + rand() * 60; k++) queue.push(Object.keys(methods)[Math.floor(rand() * 3)]);   // bursts
      if (rand() < 0.02) queue.push('getTransaction');   // steady trickle
      for (let i = 0; i < queue.length; i++) {
        const m = queue[i], bg = i % 3 === 0 ? 2 : 0;
        if (!win[m].ready(bg) || !total.ready(bg)) continue;
        win[m].spend(); total.spend();
        ep[m].call(c.t); epTotal.call(c.t);
        queue.splice(i--, 1);
      }
      c.t += 10;
    }
    for (const m of Object.keys(methods)) assert.equal(ep[m].refused, 0, `run ${run} ${m}`);
    assert.equal(epTotal.refused, 0, `run ${run} total`);
    assert.ok(epTotal.ok > 300, `run ${run} sent ${epTotal.ok}`);
  }
});

test('totalMax limits all methods together; "Connection rate limits exceeded" fills it and cools the upstream', async () => {
  let refuse = false;
  const a = await limitedRpc(() => (refuse ? { status: 429, headers: { 'retry-after': '10' }, error: { code: 429, message: 'Connection rate limits exceeded' } } : { headers: { 'x-ratelimit-connrate-limit': '6', 'x-ratelimit-connrate-remaining': '39' } }));
  const c = clock(), p = new Pool([windowed(a.url, { totalMax: 5 })], { now: c.now, maxWaitMs: 150 });
  await p.call('getSlot', []);
  assert.equal(p.status()[0].total.max, 6, 'the stated limit replaces totalMax');
  for (const m of ['getBalance', 'getSlot', 'getAccountInfo', 'getBalance']) await p.call(m, ['x']);
  await assert.rejects(p.call('getEpochInfo', []), BusyError, 'the sixth call of any method waits: 5 + 1 > 6 - 0.5');
  assert.equal(a.calls.length, 5);
  assert.deepEqual(p.status()[0].total, { max: 6, used: 5 });
  c.t += 21_100;
  refuse = true;
  const out = await p.call('getBalance', ['y']).catch(e => e);
  assert.ok(out instanceof BusyError);
  assert.deepEqual(p.status()[0].cooling, ['*'], 'the whole upstream cools');
  assert.equal(p.status()[0].total.used, 6, 'and the shared window is full');
  assert.equal(limits(p, 'getBalance').used, 1, 'the method window only holds the call itself');
  a.close();
});

test('maxInflight caps requests that are sent and not yet answered', async () => {
  let running = 0, most = 0;
  const srv = http.createServer((req, res) => {
    running++; most = Math.max(most, running);
    req.resume();
    req.on('end', () => setTimeout(() => { running--; res.writeHead(200, { 'content-type': 'application/json' }); res.end('{"jsonrpc":"2.0","id":1,"result":1}'); }, 50));
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  const p = new Pool([windowed(`http://127.0.0.1:${srv.address().port}`, { methodMax: 1000, maxInflight: 3 })]);
  await Promise.all(Array.from({ length: 12 }, (_, i) => p.call('getBalance', [`a${i}`])));
  assert.equal(most, 3);
  assert.equal(p.upstreams[0].inflight, 0);
  assert.deepEqual([p.status()[0].inflight, p.status()[0].maxInflight], [0, 3]);
  assert.throws(() => validateConfig({ http: [{ name: 'k', url: 'https://x.example', rps: 1, maxInflight: 0 }] }), /maxInflight \(k\) must be a positive whole number/);
  srv.close();
});

test('the stated limit replaces the default: 150 lets more through, 0 marks the method refused', async () => {
  const a = await limitedRpc(m => ({ headers: { 'x-ratelimit-method-limit': m.method === 'getSlot' ? '150' : '0', 'x-ratelimit-method-remaining': m.method === 'getSlot' ? '149' : '0' } }));
  const c = clock(), p = new Pool([windowed(a.url)], { now: c.now, maxWaitMs: 200 });
  await p.call('getSlot', []);
  assert.equal(limits(p, 'getSlot').max, 150);
  for (let i = 0; i < 40; i++) await p.call('getSlot', []);
  assert.equal(a.calls.filter(x => x === 'getSlot').length, 41, 'no waiting past 10');
  await p.call('getTokenLargestAccounts', ['m']);
  assert.equal(limits(p, 'getTokenLargestAccounts').max, 0);
  assert.deepEqual(p.status()[0].refuses, ['getTokenLargestAccounts']);
  const again = await p.call('getTokenLargestAccounts', ['m']);
  assert.match(again.error.message, /no free upstream serves getTokenLargestAccounts/);
  assert.equal(a.calls.filter(x => x === 'getTokenLargestAccounts').length, 1);
  a.close();
});

test('remaining below our own count pads the log: another program on this IP spent part of the window', async () => {
  const a = await limitedRpc((m, n) => ({ headers: { 'x-ratelimit-method-limit': '10', 'x-ratelimit-method-remaining': String(Math.max(0, 3 - (n - 1))) } }));
  const c = clock(), p = new Pool([windowed(a.url)], { now: c.now, maxWaitMs: 300 });
  await p.call('getTransaction', ['a']);
  assert.deepEqual(limits(p, 'getTransaction'), { max: 10, used: 7 }, 'the endpoint says 3 left, so 7 are used');
  for (let i = 0; i < 2; i++) await p.call('getTransaction', [`b${i}`]);
  await assert.rejects(p.call('getTransaction', ['c']), BusyError, 'the window is spent');
  assert.equal(a.calls.length, 3);
  // A remaining above our count changes nothing: we never trust it to send more.
  const b = await limitedRpc(() => ({ headers: { 'x-ratelimit-method-limit': '10', 'x-ratelimit-method-remaining': '9' } }));
  const q = new Pool([windowed(b.url)], { now: c.now });
  for (let i = 0; i < 5; i++) await q.call('getTransaction', [`d${i}`]);
  assert.deepEqual(limits(q, 'getTransaction'), { max: 10, used: 5 });
  a.close(); b.close();
});

test('a 429 fills the window and cools the method for retry-after', async () => {
  const a = await limitedRpc((m, n) => (n === 2 ? { status: 429, headers: { 'retry-after': '10' }, error: { code: 429, message: 'Too many requests for a specific RPC call' } } : {}));
  const c = clock(), p = new Pool([windowed(a.url)], { now: c.now, maxWaitMs: 300 });
  await p.call('getTransaction', ['a']);
  await assert.rejects(p.call('getTransaction', ['b']), BusyError);
  assert.deepEqual(limits(p, 'getTransaction'), { max: 10, used: 10 });
  assert.deepEqual(p.status()[0].cooling, ['getTransaction']);
  assert.equal(p.status()[0].limited, 1);
  assert.equal(a.calls.length, 2);
  c.t += 21_100;   // past the cooldown and past the time a send weighs anything
  assert.deepEqual(await p.call('getTransaction', ['c']), { result: 1 });
  a.close();
});

test('background leaves 2 of the window unused; room says who could send now', async () => {
  const a = await limitedRpc(), c = clock();
  const p = new Pool([windowed(a.url)], { now: c.now, maxWaitMs: 150 });
  assert.equal(p.room('getSignaturesForAddress', 'background'), true);
  for (let i = 0; i < 7; i++) await p.call('getSignaturesForAddress', [`x${i}`], { priority: 'background' });
  assert.equal(p.room('getSignaturesForAddress', 'background'), false);
  assert.equal(p.room('getSignaturesForAddress', 'normal'), true);
  assert.equal(p.room('getTransaction', 'background'), true, 'per method');
  await assert.rejects(p.call('getSignaturesForAddress', ['y'], { priority: 'background' }), BusyError);
  await p.call('getSignaturesForAddress', ['z1']);
  await p.call('getSignaturesForAddress', ['z2'], { priority: 'live' });
  assert.equal(p.room('getSignaturesForAddress', 'live'), false);
  assert.equal(a.calls.length, 9);
  // A window of 1: background may take it, like a bucket with a burst of 1.
  const one = new Pool([windowed(a.url, { methodMax: 1 })], { now: c.now });
  assert.equal(one.room('getSlot', 'background'), true);
  // No upstream serves it: no room.
  assert.equal(new Pool([]).room('getSlot'), false);
  a.close();
});

test('an upstream without windowSecs keeps its bucket and shows no limits', async () => {
  const a = await limitedRpc(() => ({ headers: { 'x-ratelimit-method-limit': '1', 'x-ratelimit-method-remaining': '0' } }));
  const p = new Pool([{ name: 'b', url: a.url, rps: 1000, methodRps: 1000, burst: 1000, history: true }]);
  for (let i = 0; i < 20; i++) await p.call('getTransaction', [`s${i}`]);
  assert.equal(a.calls.length, 20, 'headers are not read without windowSecs');
  assert.equal(p.status()[0].limits, undefined);
  assert.equal(p.room('getTransaction'), true);
  a.close();
});

test('the solana default and the config fields', () => {
  assert.throws(() => validateConfig({ http: [{ name: 'k', url: 'https://x.example', rps: 1, windowSecs: 0 }] }), /http\[0\]\.windowSecs \(k\) must be a positive number/);
  assert.throws(() => validateConfig({ http: [{ name: 'k', url: 'https://x.example', rps: 1, windowSecs: 10, methodMax: 1.5 }] }), /http\[0\]\.methodMax \(k\) must be a positive whole number/);
  assert.doesNotThrow(() => validateConfig({ http: [{ name: 'k', url: 'https://x.example', rps: 40, windowSecs: 10, methodMax: 10 }] }));
});

test('concurrent callers never send past the window', async () => {
  const a = await limitedRpc(), c = clock();
  const p = new Pool([windowed(a.url)], { now: c.now, maxWaitMs: 400 });
  const all = await Promise.all(Array.from({ length: 30 }, (_, i) => p.call('getTransaction', [`s${i}`]).catch(e => e)));
  assert.equal(a.calls.length, 9);
  assert.equal(all.filter(x => x instanceof BusyError).length, 21);
  await until(() => p.waiting === 0);
  a.close();
});

test('a freed slot wakes one foreground waiter and respects promotion without bypassing limits', async () => {
  const p = new Pool([windowed('unused', { maxInflight: 1 })]);
  const u = p.upstreams[0], order = [], promoted = { priority: 'background' };
  const waits = [{ priority: 'background' }, promoted, {}].map((options, i) =>
    u.waitForSlot(options, 60000).then(() => order.push(i)));
  promoted.priority = 'live';
  u.wakeSlot();
  assert.equal(u.waiters.size, 2);
  u.wakeSlot();
  u.wakeSlot();
  await Promise.all(waits);
  assert.deepEqual(order, [1, 2, 0]);
  assert.equal(u.waiters.size, 0);
});
