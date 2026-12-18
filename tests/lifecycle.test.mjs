// Item 3: subscription lifecycle, ownership and notification names.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep, logsLive } from './helpers.mjs';

async function boot(chainOpts, hubOptions = {}) {
  const c = await fakeChain(chainOpts), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, ...hubOptions } });
  return { c, s, done: async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const badAddr = m => (m.params?.[0]?.mentions?.[0] === 'BAD' ? { code: -32602, message: 'bad address' } : null);

test('transactionSubscribe with one refused address returns the error and leaves nothing behind', async () => {
  const { c, s, done } = await boot({ reject: badAddr });
  const a = await connect(s.port);
  const ack = await a.send(1, 'transactionSubscribe', [{ accountInclude: ['GOOD', 'BAD'] }, {}]);
  assert.equal(ack.error?.message, 'bad address');
  assert.equal(s.hub.subs.size, 0);
  assert.equal(s.hub.ids.size, 0);
  assert.equal(s.hub.txSubs.size, 0);
  assert.equal(await until(() => logsLive(c) === 0), true, 'the good address is unsubscribed upstream');
  a.ws.close(); await done();
});

test('a client that leaves while transactionSubscribe is subscribing takes all of it down', async () => {
  const { c, s, done } = await boot({ ackDelay: 300 });
  const a = await connect(s.port);
  a.send(1, 'transactionSubscribe', [{ accountInclude: ['W1', 'W2'] }, {}]);
  await sleep(60); a.ws.close(); await sleep(700);
  assert.equal(s.hub.subs.size, 0);
  assert.equal(s.hub.txSubs.size, 0);
  assert.equal(logsLive(c), 0, 'late acks are unsubscribed upstream');
  c.add('later');
  await sleep(200);
  assert.equal(s.gateway.counts.getTransaction ?? 0, 0, 'no getTransaction spent on a closed client');
  await done();
});

test('an ack for a subscription nobody wants any more is unsubscribed, not registered', async () => {
  const { c, s, done } = await boot({ ackDelay: 300 });
  const a = await connect(s.port);
  a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  await sleep(60); a.ws.close(); await sleep(700);
  assert.equal(s.hub.subs.size, 0);
  assert.equal(logsLive(c), 0);
  assert.ok(c.wsLog.includes('logsUnsubscribe'));
  assert.equal(s.hub.light.byUpstreamId.size, 0);
  await done();
});

test('a client cannot unsubscribe another client\'s id', async () => {
  const { s, done } = await boot();
  const a = await connect(s.port), b = await connect(s.port);
  const ack = await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  const tx = await a.send(2, 'transactionSubscribe', [{ accountInclude: ['W1'] }, {}]);
  assert.equal((await b.send(1, 'logsUnsubscribe', [ack.result])).result, false);
  assert.equal((await b.send(2, 'transactionUnsubscribe', [tx.result])).result, false);
  const inner = s.hub.txSubs.get(tx.result).inner[0];
  assert.equal((await a.send(3, 'logsUnsubscribe', [inner])).result, false, 'the inner ids of a transaction sub are not the client\'s');
  assert.equal(s.hub.subs.size, 2);
  assert.equal((await a.send(4, 'logsUnsubscribe', [ack.result])).result, true);
  assert.equal((await a.send(5, 'transactionUnsubscribe', [tx.result])).result, true);
  assert.equal(s.hub.subs.size, 0);
  a.ws.close(); b.ws.close(); await done();
});

test('a subscribe the upstream never answers fails after the ack timeout and is dropped', async () => {
  const { c, s, done } = await boot({ ackDelay: 1500 }, { ackMs: 300 });
  const a = await connect(s.port);
  const t = Date.now();
  const ack = await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  assert.ok(Date.now() - t < 1000);
  assert.equal(ack.error?.code, -32000);
  assert.match(ack.error.message, /did not answer/);
  assert.equal(s.hub.subs.size, 0);
  assert.equal(s.hub.ids.size, 0);
  assert.equal(await until(() => c.wsLog.includes('logsUnsubscribe') && logsLive(c) === 0, 5000), true, 'the late ack is unsubscribed');
  a.ws.close(); await done();
});

test('an upstream rejection fails every client that joined the subscription', async () => {
  const { s, done } = await boot({ ackDelay: 150, reject: badAddr });
  const a = await connect(s.port), b = await connect(s.port);
  const [x, y] = await Promise.all([a.send(1, 'logsSubscribe', [{ mentions: ['BAD'] }, {}]), b.send(1, 'logsSubscribe', [{ mentions: ['BAD'] }, {}])]);
  assert.equal(x.error?.message, 'bad address');
  assert.equal(y.error?.message, 'bad address', 'the second client does not keep an id for a dead subscription');
  assert.equal(s.hub.ids.size, 0);
  assert.equal(s.hub.subs.size, 0);
  a.ws.close(); b.ws.close(); await done();
});

test('a subscription type missing from the table still gets a named notification', async () => {
  const { c, s, done } = await boot();
  const a = await connect(s.port);
  await a.send(1, 'blockSubscribe', ['all']);
  const [id] = [...c.live].find(([, l]) => l.method === 'blockSubscribe');
  c.live.get(id).ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'blockNotification', params: { subscription: id, result: { context: { slot: 1 }, value: {} } } }));
  await until(() => a.got.length === 1);
  assert.equal(a.got[0].method, 'blockNotification');
  a.ws.close(); await done();
});

test('accountExclude or accountRequired with base64 is refused, with json it filters', async () => {
  const { s, done } = await boot();
  const a = await connect(s.port);
  const r1 = await a.send(1, 'transactionSubscribe', [{ accountInclude: ['W1'], accountExclude: ['X'] }, {}]);
  assert.equal(r1.error?.code, -32602);
  assert.match(r1.error.message, /json or jsonParsed/);
  const r2 = await a.send(2, 'transactionSubscribe', [{ accountInclude: ['W1'], accountRequired: ['X'] }, { encoding: 'base64' }]);
  assert.equal(r2.error?.code, -32602);
  assert.equal(s.hub.subs.size, 0);
  const r3 = await a.send(3, 'transactionSubscribe', [{ accountInclude: ['W1'], accountExclude: ['X'] }, { encoding: 'json' }]);
  assert.equal(typeof r3.result, 'number');
  a.ws.close(); await done();
});
