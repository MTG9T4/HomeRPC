// Item 1: bad upstream frames and crash handling.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { rmSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { join } from 'node:path';
import { start } from '../src/server.mjs';
import { fakeChain, connect, until, up, tmp } from './helpers.mjs';

test('a non-JSON upstream frame is counted and ignored, and the stream keeps going', async () => {
  const c = await fakeChain({ onFrame: (ws, m) => { if (m.method !== 'logsSubscribe') return; ws.send('<html>502 Bad Gateway</html>'); ws.send('42'); } }), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url)], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0 } });
  const a = await connect(s.port);
  const ack = await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  assert.equal(typeof ack.result, 'number');
  await until(() => s.hub.status().badFrames.light >= 2);
  c.add('after-garbage');
  assert.equal(await until(() => a.got.length === 1), true);
  assert.equal(s.hub.status().badFrames.light, 2);
  a.ws.close();
  await s.stop(); c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

const serverUrl = pathToFileURL(join(import.meta.dirname, '..', 'src', 'server.mjs')).href;
const run = body => spawnSync(process.execPath, ['--no-warnings', '--input-type=module', '-e', `import { installCrashHandlers } from ${JSON.stringify(serverUrl)}; installCrashHandlers(); ${body}`], { encoding: 'utf8', timeout: 10_000 });

test('an unhandled rejection is logged with a timestamp and the process keeps running', () => {
  const r = run(`Promise.reject(new Error('nobody awaited me')); setTimeout(() => { console.log('still here'); }, 100);`);
  assert.equal(r.status, 0);
  assert.match(r.stderr, /^\d{4}-\d\d-\d\dT[\d:.]+Z unhandledRejection: Error: nobody awaited me/m);
  assert.match(r.stdout, /still here/);
});

test('an uncaught exception is logged with its stack and exits 1 for the supervisor', () => {
  const r = run(`setTimeout(() => { throw new Error('boom'); }, 10); setTimeout(() => { console.log('should not print'); }, 500);`);
  assert.equal(r.status, 1);
  assert.match(r.stderr, /uncaughtException: Error: boom\n\s+at /);
  assert.doesNotMatch(r.stdout, /should not print/);
});
