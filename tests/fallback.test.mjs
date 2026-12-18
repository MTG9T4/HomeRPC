import test from 'node:test';
import assert from 'node:assert/strict';
import { writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { start } from '../src/server.mjs';
import { validateConfig } from '../src/upstreams.mjs';
import { fakeRpc, up, tmp, connect } from './helpers.mjs';

const marker = 'fixture' + 'Value';
async function setup(t, handle) {
  const dir = tmp(), logs = [];
  const primary = await fakeRpc(m => m.method === 'getBalance' ? { error: { code: -32602, message: 'bad' } }
    : m.method === 'getVersion' ? { status: 503, body: {} } : { result: 100 });
  const spare = await fakeRpc(handle);
  const fallback = { url: spare.url + '/?' + new URLSearchParams({ key: marker }),
    headers: { authorization: 'Bearer ' + marker }, waitMs: 0 };
  writeFileSync(join(dir, 'upstreams.json'), JSON.stringify({ fallback }));
  const token = 'x'.repeat(43);
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ token }));
  const s = await start({ port: 0, dataDir: dir, upstreams: [up('primary', primary.url)], wsUrl: 'ws://127.0.0.1:9', log: l => logs.push(l) });
  t.after(async () => { await s.stop(); spare.close(); primary.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  const url = 'http://127.0.0.1:' + s.port;
  const post = (body, tunnel = false) => fetch(url + (tunnel ? '/t/' + token : ''), {
    method: 'POST', headers: tunnel ? { 'cf-ray': 'test' } : {}, body: JSON.stringify(body) });
  return { post, s, logs, spare, primary, url, status: async () => (await fetch(url + '/status')).json() };
}

test('forward only declined and overflowing items, retain ids and tunnel 503 contract', async t => {
  const f = await setup(t, (m, req) => ({ result: req.headers.authorization === 'Bearer ' + marker &&
    req.url.includes(marker) ? 'spare' : 'wrong credentials' }));
  const calls = ['getAsset', 'getSlot', 'getBalance', 'getVersion', 'homerpcTracked'].map((method, id) => ({ method, id }));
  const result = await (await f.post(calls)).json();
  assert.deepEqual(result.map(r => r.id), [0, 1, 2, 3, 4]);
  assert.deepEqual(result.map(r => r.result), ['spare', 100, undefined, 'spare', []]);
  assert.equal(result[2].error.code, -32602);
  assert.equal((await f.post(calls, true)).status, 503);
  assert.equal(f.spare.calls.length, 2);
  f.s.pool.upstreams[0].coolUntil.set('*', Date.now() + 60000);
  const busy = await (await f.post({ method: 'getBlockHeight', id: 'client' })).json();
  assert.equal(busy.result, 'spare');
  assert.equal(busy.id, 'client');
  const client = await connect(f.s.port);
  assert.equal((await client.send(5, 'getAsset', {})).result, 'spare');
  client.ws.close();
  const st = await f.status();
  assert.deepEqual(st.fallback.reasons, { declined: 2, noAnswer: 1, busy: 1 });
  assert.equal(st.fallback.forwarded, 4);
  assert.equal(st.tunnelHttp.fallback, 5);
  assert.equal(JSON.stringify([st, f.logs]).includes(marker), false);
});

test('reflected secrets, invalid replies and provider diagnostics stay private', async t => {
  const f = await setup(t, m => m.params[0] === 1 ? { error: { code: -32001, message: marker, data: marker } }
    : m.params[0] === 2 ? { result: { reflected: marker } } : { status: 500, body: marker });
  for (const n of [1, 2, 3]) {
    const out = await (await f.post({ method: 'getAsset', params: [n] })).json();
    assert.ok(out.error);
    assert.equal(JSON.stringify(out).includes(marker), false);
  }
  assert.equal((await f.status()).fallback.failed, 3);
  assert.equal(JSON.stringify(f.logs).includes(marker), false);
  for (const fallback of [{ url: marker }, { url: 'http://example.org' }, { url: f.url, headers: { bad: marker + '\n' } }])
    assert.throws(() => validateConfig({ fallback }), e => !e.message.includes(marker));
});
