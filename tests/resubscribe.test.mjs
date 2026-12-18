// Review 2, R4: an upstream error on the resubscribe after a reconnect keeps the subscription and retries it.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp } from './helpers.mjs';

test('a refused resubscribe is retried with a backoff until acked, and the client keeps its stream', { timeout: 30_000 }, async () => {
  let refusals = 2;   // the second connection refuses the coin twice, then serves it
  const c = await fakeChain({ reject: (m, conn) => (conn === 2 && m.method === 'logsSubscribe' && refusals-- > 0 ? { code: -32005, message: 'node is busy, try again' } : null) });
  const dir = tmp(), lines = [];
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 }, log: t => lines.push(t) });
  const a = await connect(s.port);
  let closed = false;
  a.ws.addEventListener('close', () => { closed = true; });
  const ack = await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  c.cut();
  await until(() => s.hub.resubscribeFailures === 1, 4000);
  assert.equal(s.hub.subs.size, 1, 'kept');
  assert.equal(s.hub.status().detached, 1);
  assert.ok(lines.some(l => /resubscribe logsSubscribe COIN refused \(-32005 node is busy, try again\), retry in 2000 ms/.test(l)), lines.join('\n'));
  await until(() => s.hub.resubscribeFailures === 2, 4000);
  assert.ok(lines.some(l => /retry in 4000 ms/.test(l)), 'doubling');
  assert.equal(await until(() => s.hub.status().detached === 0, 8000), true, 'acked on the third try');
  c.add('after');
  assert.equal(await until(() => a.got.some(m => m.params.result.value.signature === 'after'), 3000), true);
  assert.equal(a.got.find(m => m.params.result.value.signature === 'after').params.subscription, ack.result, 'same id as before');
  assert.equal(closed, false);
  a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a first subscribe the upstream refuses still fails its clients', async () => {
  const c = await fakeChain({ reject: m => (m.method === 'logsSubscribe' ? { code: -32602, message: 'bad address' } : null) }), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000 } });
  const a = await connect(s.port);
  assert.equal((await a.send(1, 'logsSubscribe', [{ mentions: ['BAD'] }, {}])).error.message, 'bad address');
  assert.equal(s.hub.subs.size, 0);
  assert.equal(s.hub.resubscribeFailures, 0);
  a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
