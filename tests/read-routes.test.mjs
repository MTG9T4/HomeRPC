import test from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { writeFileSync, rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { runCheck } from '../src/check.mjs';
import { loadUpstreams } from '../src/upstreams.mjs';
import { fakeRpc, up, until, tmp } from './helpers.mjs';
import { MAINNET, SAMPLE, SLOT } from '../src/overflow.mjs';
import { ReadRoutes, readRoutes } from '../src/read-routes.mjs';
import { Gateway } from '../src/gateway.mjs';
import { validateConfig } from '../src/upstreams.mjs';

const key = ['private', 'fixture'].join('-');
const route = (host = 'a.alchemy.com') => ({ url: 'https://' + host + '/' + key,
  period: '2026-12', history: false, rps: 5, credits: 10, costs: { getSlot: 1, getGenesisHash: 1, getBalance: 3 } });
const archive = () => ({ ...route('b.quiknode.pro'), history: true, costs: { ...route().costs, getTransaction: 2 } });
const sample = { slot: SLOT, meta: { err: null }, transaction: { signatures: [SAMPLE] } };
const values = { getSlot: SLOT, getGenesisHash: MAINNET, getBalance: { context: { slot: SLOT }, value: 5 }, getTransaction: sample };
const reference = { async call(m) { return { result: values[m] }; } };
const ok = result => Response.json({ jsonrpc: '2.0', id: 1, result });
function setup(t, list) {
  const file = join(tmp(), 'ledger.sqlite');
  const f = { time: Date.UTC(2026, 11, 18), calls: [] };
  f.boot = () => {
    f.routes?.stop();
    f.routes = new ReadRoutes(readRoutes({ readRoutes: list }), file, {
      now: () => f.time, sleep: async ms => { f.time += ms; },
      fetcher: async (url, opts) => {
        assert.equal(opts.redirect, 'error');
        const { method } = JSON.parse(opts.body);
        f.calls.push([new URL(url).hostname, method]);
        return f.reply ? f.reply(method) : ok(values[method]);
      },
    });
    return f.routes;
  };
  f.boot();
  t.after(() => f.routes.stop());
  return f;
}

test('read providers have fixed identities, methods and safe diagnostics', () => {
  for (const list of [[route(), route('alias.alchemy.com')], [route('alchemy.com.invalid')],
    [{ ...route(), name: key }], [{ ...route(), costs: { ...route().costs, sendTransaction: 1 } }],
    [{ ...route(), costs: archive().costs }], [{ ...route(), credits: -1 }]]) {
    assert.throws(() => validateConfig({ readRoutes: list }), e => !e.message.includes(key));
  }
  assert.throws(() => validateConfig({ readRoutes: [route()], fallback: { url: route('another.alchemy.com').url } }));
});

test('probes and rejected reads spend before dispatch, no overage across concurrent calls or restart', async t => {
  const f = setup(t, [{ ...route(), credits: 5 }]), r = f.routes;
  await r.qualify(reference);
  f.time += 1000;
  f.reply = () => ok({ ...values.getBalance, echo: key });
  const out = await Promise.all(Array.from({ length: 30 }, () => r.tryRead('getBalance', ['address'])));
  assert(out.every(x => x === undefined));
  assert.equal(f.calls.length, 3);
  assert.equal(r.status()[0].remaining, 0);
  f.time += 1000;
  f.boot();
  await f.routes.qualify(reference);
  assert.equal(f.routes.status()[0].remaining, 0);
  assert.equal(f.calls.length, 3);
  assert(!JSON.stringify(f.routes.status()).includes(key));
});

test('429 dates and seconds survive restart, stale periods and bad envelopes fail closed', async t => {
  const f = setup(t, [route()]);
  for (const date of [false, true]) {
    const r = f.routes;
    r.routes[0].state = 'ready';
    f.reply = () => new Response(key, { status: 429, headers: { 'retry-after': date ? new Date(f.time + 60000).toUTCString() : '60' } });
    assert.equal(await r.tryRead('getSlot', []), undefined);
    assert.equal(f.boot().status()[0].next, f.time + 60000);
    f.routes.routes[0].state = 'ready';
    f.time += 59000;
    assert.equal(await f.routes.tryRead('getSlot', []), undefined);
    f.time += 1000;
  }
  assert.equal(f.calls.length, 2);
  f.reply = () => Response.json({ jsonrpc: '2.0', id: 2, result: SLOT });
  assert.equal(await f.routes.tryRead('getSlot', []), undefined);
  f.time = Date.UTC(2027, 0, 1);
  assert.equal(f.routes.status()[0].remaining, 0);
});

test('only eligible local misses use personal capacity, never signed sends, unqualified nulls or wrong signatures', async t => {
  const f = setup(t, [archive(), route()]), r = f.routes;
  await r.qualify(reference);
  f.time += 1000;
  const pool = { room: () => false, call: async () => ({ result: 'normal' }), broadcast: async () => ({ result: 'broadcast' }) };
  const g = new Gateway({ pool, routes: r });
  t.after(() => g.stop());
  const local = { personal: true };
  assert.equal((await g.rpc('getBalance', ['a'], local)).result.value, 5);
  assert.equal(f.calls.at(-1)[0], 'a.alchemy.com');
  assert.equal((await g.rpc('getBalance', ['b'])).result, 'normal');
  assert.equal((await g.rpc('sendTransaction', ['signed'], local)).result, 'broadcast');
  assert.equal((await g.rpc('simulateTransaction', ['signed'], local)).result, 'normal');
  assert.equal(await r.tryRead('sendTransaction', ['signed']), undefined);
  assert.equal(await r.tryRead('getTransaction', ['wrong']), undefined);
  assert.equal(f.calls.at(-1)[0], 'b.quiknode.pro');
  f.time += 1000;
  f.reply = () => ok(null);
  assert.equal(await r.tryRead('getTransaction', [SAMPLE]), undefined);
  assert(!f.calls.some(([,m]) => m.includes('send') || m.includes('simulate')));
});

test('recent latency and remaining budget change the winner, wrong chain disables a route', async t => {
  const f = setup(t, [route(), route('a.chainstack.com')]), r = f.routes;
  await r.qualify(reference);
  f.time += 1000;
  r.routes[0].latency = 65;
  r.routes[1].latency = 60;
  await r.tryRead('getBalance', ['a']);
  assert.equal(f.calls.at(-1)[0], 'a.chainstack.com');
  f.time += 1000;
  await r.tryRead('getBalance', ['b']);
  assert.equal(f.calls.at(-1)[0], 'a.alchemy.com');
  f.reply = () => ok('other');
  await f.boot().qualify(reference);
  assert(f.routes.status().every(x => x.state === 'disabled'));
});

test('local HTTP routing, status and check keep credentials private and tunnel still hands back', async t => {
  const dataDir = tmp(), reads = [], lines = [];
  const primary = await fakeRpc(({ method }) => ({ result: values[method] ?? 'regular' }));
  const url = primary.url, cfg = up('regular', url);
  const token = 'off' + 'line';
  writeFileSync(join(dataDir, 'tunnel.json'), JSON.stringify({ token }));
  writeFileSync(join(dataDir, 'upstreams.json'), JSON.stringify({
    readRoutes: [route()], combineAccounts: true, denseHistory: true, tunnelWaitMs: 0,
  }));
  let clock = Date.UTC(2026, 11, 18);
  const s = await start({ dataDir, port: 0, upstreams: [cfg], wsUrl: 'ws://127.0.0.1:9',
    routeOptions: { now: () => clock, sleep: async ms => { clock += ms; },
      fetcher: async (url, opts) => {
        const { method } = JSON.parse(opts.body);
        reads.push(method);
        return ok(values[method]);
      } } });
  t.after(async () => { await s.stop(); primary.close(); rmSync(dataDir, { recursive: true, force: true, maxRetries: 20 }); });
  const base = 'http://127.0.0.1:' + s.port;
  assert.ok(await until(() => s.gateway.routes.status()[0].state === 'ready'));
  clock += 1000;
  s.pool.upstreams[0].coolUntil.set('getBalance', Date.now() + 60000);
  const post = (remote, method) => fetch(base + (remote ? '/t/' + token : '/'), {
    method: 'POST', headers: remote ? { 'cf-ray': 'fake' } : {},
    body: JSON.stringify({ id: 8, method, params: ['a'] }),
  });
  assert.equal((await post(true, 'getBalance')).status, 503);
  assert.deepEqual((await (await post(false, 'getBalance')).json()).result, values.getBalance);
  assert.equal((await (await post(false, 'sendTransaction')).json()).result, 'regular');
  const status = await (await fetch(base + '/status')).json();
  assert.equal(status.readRoutes[0].remaining, 5);
  assert.equal(status.handedBack.busy, 1);
  assert.equal(status.accounts.eligible, 0);
  assert.equal(status.denseHistory.attempts, 0);
  await runCheck({ ...loadUpstreams(dataDir, { http: [cfg], ws: [] }), port: s.port, dataDir, print: x => lines.push(x) });
  assert.deepEqual(reads, ['getGenesisHash', 'getSlot', 'getBalance']);
  assert(!JSON.stringify([status, lines]).includes(key));
  assert(lines.some(x => x.includes('5 credits left')));
});
