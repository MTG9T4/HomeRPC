// Item 8: upstreams from data/upstreams.json.
import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { writeFileSync, readFileSync, rmSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { Pool, DEFAULT_UPSTREAMS } from '../src/pool.mjs';
import { validateConfig, loadUpstreams, DEFAULT_WS, DEFAULT_TUNNEL_DECLINE } from '../src/upstreams.mjs';
import { start } from '../src/server.mjs';
import { turnOn } from '../src/control.mjs';
import { fakeRpc, fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

const query = new URLSearchParams({ 'api-key': ['SECRET', 'KEY123'].join('') });
const KEYED = 'https://mainnet.example.com/?' + query;
const bad = (cfg, re) => assert.throws(() => validateConfig(cfg), e => { assert.match(e.message, re); assert.equal(e.message.includes('SECRETKEY123'), false, 'never echoes a URL'); return true; });

test('a bad config names the field and never the URL', () => {
  bad({ http: [{ name: 'k', url: KEYED, rps: 0 }] }, /^upstreams\.json: http\[0\]\.rps \(k\) must be a positive number$/);
  bad({ http: [{ name: 'k', url: KEYED, rps: 1, onyl: ['x'] }] }, /http\[0\] has an unknown field "onyl"/);
  bad({ http: [{ name: 'k', url: 'ftp://x?' + query, rps: 1 }] }, /http\[0\]\.url \(k\) must be an http/);
  bad({ http: [{ name: 'k', url: KEYED, rps: 1, only: [] }] }, /http\[0\]\.only \(k\) must be a non-empty list/);
  bad({ http: [{ name: 'k', url: KEYED, rps: 1, dailyCap: 1.5 }] }, /http\[0\]\.dailyCap \(k\) must be a positive whole number/);
  bad({ http: [{ name: 'k', url: KEYED, rps: 1, history: 'yes' }] }, /http\[0\]\.history/);
  bad({ http: [{ url: KEYED, rps: 1 }] }, /http\[0\]\.name/);
  bad({ ws: ['https://SECRETKEY123.example.com'] }, /^upstreams\.json: ws\[0\] must be a ws:\/\/ or wss:\/\/ URL$/);
  bad({ replaceDefaults: true }, /http must list at least one upstream/);
  bad({ htpp: [] }, /unknown field "htpp"/);
  bad([], /must be a JSON object/);
});

test('the file adds to the defaults, or replaces them, and names stay unique', () => {
  const dir = tmp(), f = join(dir, 'upstreams.json');
  assert.deepEqual(loadUpstreams(dir), { combineAccounts: true, http: DEFAULT_UPSTREAMS, ws: DEFAULT_WS, tunnelDecline: DEFAULT_TUNNEL_DECLINE });
  writeFileSync(f, '{}');
  assert.equal(loadUpstreams(dir).combineAccounts, true, 'grouping is on unless the file turns it off');
  writeFileSync(f, JSON.stringify({ combineAccounts: false }));
  assert.equal(loadUpstreams(dir).combineAccounts, false);
  writeFileSync(f, JSON.stringify({ http: [{ name: 'holders', url: KEYED, rps: 2, only: ['getTokenLargestAccounts'], dailyCap: 1000 }], ws: ['wss://two.example.com/x'] }));
  const add = loadUpstreams(dir);
  assert.deepEqual(add.http.map(u => u.name), ['solana', 'jito-slc', 'jito-ny', 'holders']);
  assert.deepEqual(add.http[3], { name: 'holders', url: KEYED, rps: 2, methodRps: 2, burst: 2, history: false, only: ['getTokenLargestAccounts'], dailyCap: 1000 });
  assert.deepEqual(add.ws, [...DEFAULT_WS, 'wss://two.example.com/x']);
  writeFileSync(f, JSON.stringify({ replaceDefaults: true, http: [{ name: 'mine', url: 'http://127.0.0.1:1', rps: 5 }], ws: ['ws://127.0.0.1:2'] }));
  assert.deepEqual(loadUpstreams(dir), { combineAccounts: true, http: [{ name: 'mine', url: 'http://127.0.0.1:1', rps: 5, methodRps: 5, burst: 5, history: false }], ws: ['ws://127.0.0.1:2'], tunnelDecline: DEFAULT_TUNNEL_DECLINE });
  writeFileSync(f, JSON.stringify({ http: [{ name: 'solana', url: KEYED, rps: 1 }] }));
  assert.throws(() => loadUpstreams(dir), /two upstreams are named "solana"/);
  writeFileSync(f, `{ "http": [ { "url": "${KEYED}", } ] }`);
  assert.throws(() => loadUpstreams(dir), e => e.message === 'upstreams.json: is not valid JSON');
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a bad file fails the start, and `on` says why before spawning anything', async () => {
  const dir = tmp();
  writeFileSync(join(dir, 'upstreams.json'), JSON.stringify({ http: [{ name: 'k', url: KEYED, rps: -1 }] }));
  await assert.rejects(start({ port: 0, dataDir: dir }), /http\[0\]\.rps \(k\)/);
  const r = await turnOn({ root: '.', dataDir: dir, port: 1, print: () => assert.fail('nothing spawned') });
  assert.equal(r.ok, false);
  assert.match(r.message, /http\[0\]\.rps \(k\) must be a positive number/);
  assert.equal(existsSync(join(dir, 'pids.json')), false);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('`only` makes an upstream the first choice for its methods and no others; `except` removes methods', async () => {
  const general = await fakeRpc(() => ({ result: 'general' })), holders = await fakeRpc(() => ({ result: 'holders' }));
  const p = new Pool([up('general', general.url), { ...up('holders', holders.url), only: ['getTokenLargestAccounts'] }, { ...up('noBal', holders.url), except: ['getBalance', 'getTokenLargestAccounts'] }]);
  p.upstreams[1].lastUsed = Date.now() + 1e9;   // least-recently-used would never pick it
  for (let i = 0; i < 3; i++) assert.equal((await p.call('getTokenLargestAccounts', ['m'])).result, 'holders');
  for (let i = 0; i < 4; i++) assert.equal((await p.call('getBalance', ['x'])).result, 'general');
  assert.equal(p.candidates('getSlot', new Set()).some(u => u.name === 'holders'), false);
  assert.equal(p.candidates('getSlot', new Set()).some(u => u.name === 'noBal'), true);
  general.close(); holders.close();
});

test('a capped upstream is used only when the others are cooling, stops at its cap, and the count survives a restart', async () => {
  const dir = tmp(), usageFile = join(dir, 'usage.json');
  const main = await fakeRpc(() => ({ result: 'main' })), spare = await fakeRpc(() => ({ result: 'spare' }));
  const cfg = [up('main', main.url), { ...up('spare', spare.url), dailyCap: 2 }];
  const p = new Pool(cfg, { usageFile, usageSaveMs: 50, maxWaitMs: 100 });
  p.upstreams[0].lastUsed = Date.now() + 1e9;
  for (let i = 0; i < 3; i++) assert.equal((await p.call('getSlot', [])).result, 'main', 'uncapped first, even when least recently used loses');
  p.upstreams[0].coolUntil.set('*', Date.now() + 60_000);
  assert.equal((await p.call('getSlot', [])).result, 'spare');
  assert.equal((await p.call('getSlot', [])).result, 'spare');
  await assert.rejects(p.call('getSlot', []), /rate limited/, 'at its cap the spare is no candidate');
  const st = p.status().find(u => u.name === 'spare');
  assert.deepEqual([st.dailyCap, st.usedToday, st.capped], [2, 2, true]);
  assert.equal(p.status().find(u => u.name === 'main').capped, undefined);
  await sleep(120);
  assert.equal(JSON.parse(readFileSync(usageFile, 'utf8')).counts.spare, 2, 'written within the save interval');
  p.stop();
  const again = new Pool(cfg, { usageFile });
  assert.equal(again.capped(again.upstreams[1]), true);
  again.usage.day = '2000-01-01';
  assert.equal(again.capped(again.upstreams[1]), false, 'a new UTC day starts at zero');
  again.stop();
  main.close(); spare.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('the hub moves to the next WebSocket URL after 3 failed connects, and status shows the host only', async () => {
  const c = await fakeChain(), dir = tmp();
  const deadPort = await new Promise(r => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
  const dead = `ws://127.0.0.1:${deadPort}/path?${query}`;
  writeFileSync(join(dir, 'upstreams.json'), JSON.stringify({ replaceDefaults: true, http: [{ name: 'a', url: c.rpc.url, rps: 1000 }], ws: [dead, c.url] }));
  const lines = [];
  const s = await start({ port: 0, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 }, log: t => lines.push(t) });
  assert.equal(s.hub.status().lanes.light.url, `127.0.0.1:${deadPort}`);
  const a = await connect(s.port);
  const ack = await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  assert.equal(typeof ack.result, 'number', 'subscribed through the second URL');
  assert.equal(s.hub.status().lanes.light.url, `127.0.0.1:${new URL(c.url).port}`);
  assert.ok(lines.some(l => /light socket moves to 127\.0\.0\.1:\d+ after 3 failed connects/.test(l)));
  assert.equal(JSON.stringify(s.hub.status()).includes('SECRETKEY123'), false);
  assert.ok(lines.every(l => !l.includes('SECRETKEY123')));
  a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a stall moves the lane to the next URL', async () => {
  const c1 = await fakeChain(), c2 = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c1.rpc.url)], wsUrl: [c1.url, c2.url], dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, tickMs: 100, stallMs: 500 } });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  // The heartbeat goes out after the coin's subscribe, so its ack can land a moment later.
  assert.equal(await until(() => c1.live.size === 2), true, 'heartbeat and COIN on the first');
  assert.equal(await until(() => [...c2.live.values()].some(l => l.method === 'logsSubscribe'), 4000), true);
  assert.ok(s.hub.light.stalls >= 1);
  a.ws.close(); await s.stop(); c1.close(); c2.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('PublicNode is opt-in and the documented JSON restores the secondary provider once', () => {
  const dir = tmp();
  try {
    const defaults = loadUpstreams(dir);
    assert(!defaults.http.some(u => u.name === 'publicnode'));
    const readme = readFileSync(join(import.meta.dirname, '..', 'README.md'), 'utf8');
    const json = readme.split('### Opt in to PublicNode')[1].split('```json')[1].split('```')[0];
    writeFileSync(join(dir, 'upstreams.json'), json);
    assert.deepEqual(loadUpstreams(dir).http.filter(u => u.name === 'publicnode'), [
      { name: 'publicnode', url: 'https://solana-rpc.publicnode.com', rps: 6, methodRps: 6, burst: 6, history: false }]);
    assert(readme.includes('a provider whose terms allow your use'));
    assert(!/Helius (competitor|replacement)/i.test(readme));
  } finally { rmSync(dir, { recursive: true, force: true, maxRetries: 20 }); }
});
