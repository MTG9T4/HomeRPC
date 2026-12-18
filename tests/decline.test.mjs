// Review 3, T1: tunnel callers get 503 for calls homerpc serves badly, so the remote gateway falls back to its paid
// endpoint. Local callers are unaffected.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import WebSocket from 'ws';
import { start } from '../src/server.mjs';
import { validateConfig, DEFAULT_TUNNEL_DECLINE } from '../src/upstreams.mjs';
import { fakeRpc, up, tmp } from './helpers.mjs';

const TOKEN = 'd'.repeat(43), HOST = 'rpc.example.com';
async function boot(cfg) {
  const a = await fakeRpc(m => ({ result: m.method === 'getTransactionsForAddress' ? { data: [] } : 1 })), dir = tmp();
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: HOST, token: TOKEN }));
  if (cfg) writeFileSync(join(dir, 'upstreams.json'), JSON.stringify({ replaceDefaults: true, http: [{ name: 'a', url: a.url, rps: 1000 }], ...cfg }));
  const s = await start({ port: 0, upstreams: [up('a', a.url)], wsUrl: 'ws://127.0.0.1:9', dataDir: dir });
  const post = (body, tunnel = true) => new Promise(resolve => {
    const headers = tunnel ? { host: HOST, 'cf-ray': 'x', 'content-type': 'application/json' } : { host: '127.0.0.1', 'content-type': 'application/json' };
    const req = http.request({ host: '127.0.0.1', port: s.port, path: tunnel ? `/t/${TOKEN}` : '/', method: 'POST', headers }, res => {
      let b = ''; res.on('data', x => { b += x; }); res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(b) }));
    });
    req.end(JSON.stringify(body));
  });
  const status = async () => (await fetch(`http://127.0.0.1:${s.port}/status`)).json();
  return { a, s, post, status, done: async () => { await s.stop(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const call = (method, id = 1) => ({ jsonrpc: '2.0', id, method, params: [] });

test('a tunnel caller gets 503 for a declined method, without touching the pool; other methods are served', async () => {
  const { a, post, status, done } = await boot();
  const r = await post(call('getTransactionsForAddress', 7));
  assert.equal(r.status, 503);
  assert.deepEqual(r.body, { jsonrpc: '2.0', id: 7, error: { code: -32601, message: 'homerpc: getTransactionsForAddress is left to the fallback endpoint' } });
  for (const m of DEFAULT_TUNNEL_DECLINE) assert.equal((await post(call(m))).status, 503, m);
  assert.equal(a.calls.length, 0, 'the pool was not used');
  const ok = await post(call('getSlot'));
  assert.equal(ok.status, 200);
  assert.equal(ok.body.result, 1);
  const st = await status();
  assert.equal(st.tunnelDeclined.getTransactionsForAddress, 2);
  assert.equal(st.tunnelDeclined.getAsset, 1);
  await done();
});

test('a batch holding any declined method gets 503 as a whole', async () => {
  const { a, post, done } = await boot();
  const r = await post([call('getSlot', 1), call('getAsset', 2)]);
  assert.equal(r.status, 503);
  assert.equal(r.body.length, 2);
  assert.match(r.body[0].error.message, /batch left to the fallback endpoint because it holds getAsset/);
  assert.match(r.body[1].error.message, /getAsset is left to the fallback endpoint/);
  assert.equal(a.calls.length, 0);
  assert.equal((await post([call('getSlot', 1), call('getSlot', 2)])).status, 200);
  await done();
});

test('local callers still get homerpc\'s own answer for declined methods', async () => {
  const { post, done } = await boot();
  const r = await post(call('getAsset'), false);
  assert.equal(r.status, 200);
  assert.match(r.body.error.message, /needs a DAS index/);
  await done();
});

test('over a tunnel socket a declined method gets the same error; a local socket is served', async () => {
  const { s, done } = await boot();
  const ask = (headers, path, m) => new Promise((resolve, reject) => {
    const w = new WebSocket(`ws://127.0.0.1:${s.port}${path}`, { headers });
    w.on('open', () => w.send(JSON.stringify(call(m, 5))));
    w.on('message', d => { resolve(JSON.parse(d)); w.close(); });
    w.on('error', reject);
  });
  const viaTunnel = await ask({ host: HOST, 'cf-ray': 'x' }, `/t/${TOKEN}`, 'getPriorityFeeEstimate');
  assert.deepEqual(viaTunnel.error, { code: -32601, message: 'homerpc: getPriorityFeeEstimate is left to the fallback endpoint' });
  assert.equal(viaTunnel.id, 5);
  assert.equal((await ask({ host: HOST, 'cf-ray': 'x' }, `/t/${TOKEN}`, 'getSlot')).result, 1);
  const local = await ask({}, '/', 'getAsset');
  assert.match(local.error.message, /DAS/, 'homerpc\'s own answer locally');
  await done();
});

test('tunnelDecline in upstreams.json replaces the default list; an empty list declines nothing', async () => {
  let b = await boot({ tunnelDecline: ['getSlot'] });
  assert.equal((await b.post(call('getSlot'))).status, 503);
  assert.equal((await b.post(call('getTokenLargestAccounts'))).status, 200);
  await b.done();
  b = await boot({ tunnelDecline: [] });
  // Not declined: homerpc tries it itself. (This fake's answer breaks the rebuild, an internal error, so since the
  // overflow work the tunnel caller still ends up at its fallback, through the hand-back and not the decline list.)
  const r = await b.post(call('getTransactionsForAddress'));
  assert.ok(b.a.calls.length > 0, 'it reached the pool');
  assert.notEqual(r.body.error?.message, 'homerpc: getTransactionsForAddress is left to the fallback endpoint');
  assert.equal((await b.status()).tunnelDeclined.getTransactionsForAddress, undefined);
  await b.done();
  assert.throws(() => validateConfig({ tunnelDecline: 'getSlot' }), /tunnelDecline must be a list of method names/);
  assert.throws(() => validateConfig({ tunnelDecline: ['get slot'] }), /tunnelDecline must be a list of method names/);
});
