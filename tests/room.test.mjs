// Round 2, R2-2: the hub starts a history pass only when the pool has room for it.
import test from 'node:test';
import assert from 'node:assert/strict';
import { rmSync } from 'node:fs';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

test('no room, no pass; room comes back, the waiting passes start', async () => {
  const c = await fakeChain(), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, tickMs: 100 } });
  let open = false;
  const asked = [];
  s.pool.room = (method, priority) => { asked.push([method, priority]); return open; };
  const history = () => c.rpc.bodies.filter(b => b.method === 'getSignaturesForAddress').map(b => b.params[0]);
  const a = await connect(s.port);
  for (let i = 0; i < 3; i++) await a.send(i + 1, 'logsSubscribe', [{ mentions: [`C${i}`] }, {}]);
  await sleep(800);
  assert.deepEqual(history(), [], 'nothing started without room');
  assert.equal(s.hub.status().unbaselined, 3);
  assert.ok(s.hub.status().roomWaits > 0);
  assert.deepEqual(asked[0], ['getSignaturesForAddress', 'background']);
  open = true;
  assert.equal(await until(() => s.hub.status().unbaselined === 0, 3000), true);
  assert.deepEqual([...new Set(history())].sort(), ['C0', 'C1', 'C2']);
  a.ws.close(); await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
