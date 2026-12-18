// Solana answers an identical subscription on the same connection with the id it already gave (measured 2026-12-18).
// The hub's own slot heartbeat is one, so a client's slotSubscribe shares its id.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

async function boot(ackDelay = 0) {
  const c = await fakeChain({ sameIds: true, autoSlot: false, ackDelay }), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, tickMs: 100 } });
  return { c, s, done: async () => { await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
const unsubs = c => c.wsLog.filter(m => /Unsubscribe$/.test(m));

test('a client gets live slots, and leaving does not stop the heartbeat', async () => {
  const { c, s, done } = await boot(), a = await connect(s.port), b = await connect(s.port);
  try {
    await a.send(1, 'slotSubscribe', []);
    assert.ok(await until(() => s.hub.light.beatId !== null));
    c.slot(10);
    assert.ok(await until(() => a.got.some(m => m.params.result.slot === 10)), 'the client saw the slot');
    const { result } = await b.send(2, 'slotSubscribe', []);
    c.slot(11);
    assert.ok(await until(() => b.got.some(m => m.params.result.slot === 11 && m.params.subscription === result)));
    a.ws.close(); b.ws.close();
    assert.ok(await until(() => s.hub.subs.size === 0));
    await sleep(100);
    c.slot(12);
    assert.ok(await until(() => s.hub.light.lastSlot === 12), 'the heartbeat still runs');
    assert.deepEqual(unsubs(c), []);
  } finally { await done(); }
});

test('two spellings of one subscription both get every log, and only the last to leave ends it', async () => {
  const { c, s, done } = await boot(), a = await connect(s.port), b = await connect(s.port);
  try {
    await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }]);
    await b.send(2, 'logsSubscribe', [{ mentions: ['COIN'] }, { commitment: 'finalized' }]);
    const saw = (x, sig) => until(() => x.got.filter(m => m.params.result.value?.signature === sig).length === 1);
    c.add('one');
    assert.ok(await saw(a, 'one') && await saw(b, 'one'));
    a.ws.close();
    assert.ok(await until(() => s.hub.subs.size === 1));
    c.add('two');
    assert.ok(await saw(b, 'two'), 'the one that stayed still gets logs');
    assert.deepEqual(unsubs(c), []);
    b.ws.close();
    assert.ok(await until(() => unsubs(c).length === 1));
  } finally { await done(); }
});

test('a subscription ended by an identical one that left is asked for again', async () => {
  const { c, s, done } = await boot(300), a = await connect(s.port), b = await connect(s.port);
  try {
    await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }]);
    const lane = s.hub.light;
    const joining = b.send(2, 'logsSubscribe', [{ mentions: ['COIN'] }, { commitment: 'finalized' }]);
    assert.ok(await until(() => s.hub.subs.size === 2));
    assert.ok([...lane.pending.values()].some(p => p.s), 'the second one is still waiting for its ack');
    a.ws.close();
    await joining;
    c.add('after');
    assert.ok(await until(() => b.got.some(m => m.params.result.value?.signature === 'after')));
    assert.equal(c.wsLog.filter(m => m === 'logsSubscribe').length, 3, 'asked again once');
    b.ws.close();
  } finally { await done(); }
});
