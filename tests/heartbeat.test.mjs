// Item 6: upstream stall watchdog, client heartbeat, slow clients, batch cap.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { rmSync } from 'node:fs';
import WebSocket from 'ws';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep, logsLive } from './helpers.mjs';

async function boot(hubOptions = {}, serverOptions = {}) {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, ...hubOptions }, ...serverOptions });
  return { c, s, done: async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}

test('the lane keeps a hidden slot heartbeat and reports it per lane', async () => {
  const { c, s, done } = await boot();
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  await until(() => s.hub.light.beatId !== null);
  c.slot(777);
  await until(() => s.hub.light.lastSlot === 777);
  const st = s.hub.status().lanes.light;
  assert.equal(st.connected, true);
  assert.equal(st.lastSlot, 777);
  assert.ok(st.lastMessageAgoMs < 1000);
  assert.equal(st.stalls, 0);
  await sleep(50);
  assert.equal(a.got.length, 0, 'the heartbeat never reaches a client');
  assert.equal(s.hub.subs.size, 1);
  a.ws.close(); await done();
});

test('a socket quiet for stallMs is closed, counted and reconnected, and its subscriptions come back', async () => {
  const { c, s, done } = await boot({ tickMs: 100, stallMs: 600 });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.baselined);
  const closes = s.hub.light.closes;
  assert.equal(await until(() => s.hub.light.stalls >= 1, 3000), true);
  await until(() => s.hub.light.closes > closes && s.hub.light.open && sub.upstreamId !== null, 3000);
  assert.ok(sub.upstreamId !== null, 'resubscribed after the stall');
  c.add('after-stall');
  assert.equal(await until(() => a.got.length === 1), true);
  a.ws.close(); await done();
});

test('a stalled socket whose close never fires is abandoned after closeWaitMs and the reconnect runs anyway', async () => {
  const { c, s, done } = await boot({ tickMs: 100, stallMs: 400, closeWaitMs: 300 });
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const sub = [...s.hub.subs.values()][0];
  await until(() => sub.upstreamId !== null);
  const stuck = s.hub.light.ws;
  stuck.close = () => {};   // a close that never completes
  assert.equal(await until(() => s.hub.light.ws && s.hub.light.ws !== stuck && s.hub.light.open, 4000), true);
  assert.ok(s.hub.light.stalls >= 1);
  await until(() => sub.upstreamId !== null);
  c.add('fresh');
  assert.equal(await until(() => a.got.some(m => m.params.result.value.signature === 'fresh')), true);
  assert.equal(a.got.filter(m => m.params.result.value.signature === 'fresh').length, 1, 'the abandoned socket delivers nothing');
  a.ws.close(); await done();
});

test('a client that does not answer a ping is terminated and its subscriptions freed', async () => {
  const { c, s, done } = await boot({}, { clientPingMs: 150 });
  const ok = await connect(s.port);
  const mute = new WebSocket(`ws://127.0.0.1:${s.port}`, { autoPong: false });
  await new Promise(r => mute.on('open', r));
  const acked = new Promise(r => mute.on('message', d => { if (JSON.parse(d).id === 1) r(); }));
  mute.send(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'logsSubscribe', params: [{ mentions: ['MUTE'] }, {}] }));
  await acked;
  assert.equal(await until(() => mute.readyState === WebSocket.CLOSED, 2000), true);
  assert.equal(s.clients.pingTimeouts, 1);
  await until(() => logsLive(c) === 0);
  assert.equal(s.hub.subs.size, 0);
  assert.equal(ok.ws.readyState, WebSocket.OPEN, 'a client that answers stays');
  ok.ws.close(); await done();
});

test('a client whose send buffer passes the limit is terminated', async () => {
  const { s, done } = await boot({}, { maxClientBuffer: 256 * 1024 });
  const w = new WebSocket(`ws://127.0.0.1:${s.port}`);
  await new Promise(r => w.on('open', r));
  const acked = new Promise(r => w.on('message', d => { if (JSON.parse(d).id === 1) r(); }));
  w.send(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'logsSubscribe', params: [{ mentions: ['BIG'] }, {}] }));
  await acked;
  w._socket.pause();   // stops reading, like a client stuck on a slow link
  const sub = [...s.hub.subs.values()][0], logs = ['x'.repeat(100_000)];
  for (let i = 0; i < 400 && s.clients.slowTerminated === 0; i++) { s.hub.deliver(sub, { context: { slot: i }, value: { signature: `big${i}`, err: null, logs } }); await sleep(1); }
  assert.equal(s.clients.slowTerminated, 1);
  await until(() => s.hub.subs.size === 0);
  assert.equal(s.hub.subs.size, 0);
  w.terminate(); await done();
});

test('a JSON-RPC batch over 100 calls is refused with -32600, 100 is fine', async () => {
  const { s, done } = await boot();
  const post = body => new Promise(resolve => {
    const req = http.request({ host: '127.0.0.1', port: s.port, path: '/', method: 'POST', headers: { 'content-type': 'application/json' } }, res => {
      let b = ''; res.on('data', x => { b += x; }); res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(b) }));
    });
    req.end(JSON.stringify(body));
  });
  const batch = n => Array.from({ length: n }, (_, i) => ({ jsonrpc: '2.0', id: i, method: 'getSlot' }));
  const big = await post(batch(101));
  assert.equal(big.body.error.code, -32600);
  const ok = await post(batch(100));
  assert.equal(ok.body.length, 100);
  assert.equal(ok.body[0].result, 1234);
  await done();
});
