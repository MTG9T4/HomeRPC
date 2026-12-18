// Review 2, R5: an upstream that refuses slotSubscribe must not make a quiet, healthy socket look stalled.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

async function boot(reject) {
  const c = await fakeChain({ reject }), dir = tmp(), lines = [];
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, stallMs: 400, tickMs: 100, closeWaitMs: 100 }, log: t => lines.push(t) });
  return { c, s, lines, done: async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}

test('a refused heartbeat turns the watchdog off for that socket, logs once, and shows heartbeat false', async () => {
  const { c, s, lines, done } = await boot(m => (m.method === 'slotSubscribe' ? { code: -32601, message: 'Method not found' } : null));
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['QUIET'] }, {}]);
  await sleep(2000);
  const st = s.hub.status().lanes.light;
  assert.equal(st.stalls, 0);
  assert.equal(st.heartbeat, false);
  assert.equal(c.connections(), 1, 'no reconnects');
  assert.equal(lines.filter(l => /refused the slotSubscribe heartbeat \(-32601 Method not found\), stall watchdog off/.test(l)).length, 1);
  c.add('still-live');
  assert.equal(await until(() => a.got.length === 1), true);
  a.ws.close(); await done();
});

test('while the heartbeat ack is outstanding the watchdog still runs', async () => {
  const { c, s, done } = await boot(() => null);
  c.wss.removeAllListeners('connection');   // a socket that accepts and never answers anything
  c.wss.on('connection', () => {});
  s.hub.subscribe({ send() {} }, 'logsSubscribe', [{ mentions: ['X'] }, {}]).catch(() => {});
  assert.equal(await until(() => s.hub.light.stalls >= 1, 3000), true);
  assert.equal(s.hub.status().lanes.light.heartbeat, null);
  await done();
});

test('an accepted heartbeat shows heartbeat true', async () => {
  const { s, done } = await boot(() => null);
  const a = await connect(s.port);
  await a.send(1, 'logsSubscribe', [{ mentions: ['X'] }, {}]);
  assert.equal(await until(() => s.hub.status().lanes.light.heartbeat === true), true);
  a.ws.close(); await done();
});
