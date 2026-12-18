// Review 2, R1: the tunnel only runs while our own server is healthy, and a failed `on` leaves nothing running.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { writeFileSync, existsSync, mkdirSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { supervise } from '../src/supervise.mjs';
import { getStatus, turnOn, foreignListener } from '../src/control.mjs';
import { runCheck } from '../src/check.mjs';
import { until, tmp, sleep } from './helpers.mjs';

const freePort = () => new Promise(r => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };
const listen = async handler => { const srv = http.createServer(handler); await new Promise(r => srv.listen(0, '127.0.0.1', r)); return srv; };

// A fake server: run number n (counted in a file) serves /status for `serveMs`, then exits. Runs past `runs` exit at once.
function fakeServer(dir, port, { serveMs = 60_000, runs = 99 } = {}) {
  const f = join(dir, 'server.mjs'), count = join(dir, 'runs.txt');
  writeFileSync(f, `import http from 'node:http'; import { readFileSync, writeFileSync, existsSync } from 'node:fs';
const n = (existsSync(${JSON.stringify(count)}) ? Number(readFileSync(${JSON.stringify(count)}, 'utf8')) : 0) + 1;
writeFileSync(${JSON.stringify(count)}, String(n));
if (n > ${runs}) process.exit(1);
http.createServer((q, r) => r.end(JSON.stringify({ ok: true, pid: process.pid }))).listen(${port}, '127.0.0.1');
setTimeout(() => process.exit(2), ${serveMs});`);
  return [process.execPath, f];
}
function fakeTunnel(dir) {
  const f = join(dir, 'tunnel.mjs'), starts = join(dir, 'tunnel-starts.txt');
  writeFileSync(f, `import { appendFileSync } from 'node:fs'; appendFileSync(${JSON.stringify(starts)}, process.pid + '\\n'); setInterval(() => {}, 1000);`);
  return { cmd: [process.execPath, f], starts: () => (existsSync(starts) ? readFileSync(starts, 'utf8').trim().split('\n').map(Number) : []) };
}

test('a server that never comes up never gets a tunnel', async () => {
  const dir = tmp(), t = fakeTunnel(dir);
  writeFileSync(join(dir, 'dying.mjs'), 'process.exit(1);');
  const sup = supervise({ dataDir: dir, port: await freePort(), server: [process.execPath, join(dir, 'dying.mjs')], cloudflared: t.cmd, log: () => {}, minBackoffMs: 200, healthMs: 100 });
  await sleep(1500);
  assert.deepEqual(t.starts(), []);
  sup.stop(); await sleep(200); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('another program answering on the port, even with JSON, is not our server: no tunnel', async () => {
  const dir = tmp(), t = fakeTunnel(dir);
  const other = await listen((q, r) => r.end(JSON.stringify({ ok: true, pid: 4 })));   // ok, but not our child's pid
  writeFileSync(join(dir, 'dying.mjs'), 'setInterval(() => {}, 1000);');
  const sup = supervise({ dataDir: dir, port: other.address().port, server: [process.execPath, join(dir, 'dying.mjs')], cloudflared: t.cmd, log: () => {}, healthMs: 100 });
  await sleep(1000);
  assert.deepEqual(t.starts(), []);
  sup.stop(); other.close(); await sleep(200); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('the tunnel starts once the server is healthy, and stops after unhealthyMs without health', async () => {
  const dir = tmp(), port = await freePort(), t = fakeTunnel(dir), lines = [];
  const sup = supervise({ dataDir: dir, port, server: fakeServer(dir, port, { serveMs: 800, runs: 1 }), cloudflared: t.cmd, log: l => lines.push(l), minBackoffMs: 100, healthMs: 100, unhealthyMs: 600 });
  assert.equal(await until(() => t.starts().length === 1, 3000), true, 'started when healthy');
  const tunnelPid = t.starts()[0];
  assert.equal(await until(() => !alive(tunnelPid), 4000), true, 'stopped once the server stayed down');
  assert.ok(lines.some(l => /stopping cloudflared/.test(l)), lines.join('\n'));
  await sleep(500);
  assert.equal(t.starts().length, 1, 'not restarted while the server is down');
  sup.stop(); await sleep(200); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a quick server restart inside unhealthyMs leaves the tunnel up', async () => {
  const dir = tmp(), port = await freePort(), t = fakeTunnel(dir);
  const sup = supervise({ dataDir: dir, port, server: fakeServer(dir, port, { serveMs: 700 }), cloudflared: t.cmd, log: () => {}, minBackoffMs: 100, healthMs: 100, unhealthyMs: 3000 });
  await until(() => t.starts().length === 1, 3000);
  await until(() => Number(readFileSync(join(dir, 'runs.txt'), 'utf8')) >= 3, 5000);
  assert.equal(Number(readFileSync(join(dir, 'runs.txt'), 'utf8')) >= 3, true, 'the server restarted');
  assert.equal(t.starts().length, 1);
  assert.equal(alive(t.starts()[0]), true);
  sup.stop(); await sleep(300); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('getStatus only counts homerpc\'s own answer as on', async () => {
  const html = await listen((q, r) => r.end('<html>localnet</html>'));
  const json = await listen((q, r) => r.end(JSON.stringify({ jsonrpc: '2.0', result: 1 })));
  const ours = await listen((q, r) => r.end(JSON.stringify({ ok: true, pid: 77 })));
  assert.equal(await getStatus(html.address().port), null);
  assert.equal(await getStatus(json.address().port), null);
  assert.equal((await getStatus(ours.address().port)).pid, 77);
  assert.equal(await foreignListener(html.address().port), true);
  assert.equal(await foreignListener(ours.address().port), false);
  assert.equal(await foreignListener(await freePort()), false);
  html.close(); json.close(); ours.close();
});

test('on refuses a port held by another program, before starting anything', async () => {
  const dir = tmp(), other = await listen((q, r) => r.end('solana-test-validator'));
  const port = other.address().port, said = [];
  const r = await turnOn({ root: 'C:/nowhere', dataDir: dir, port, print: t => said.push(t) });
  assert.equal(r.ok, false);
  assert.equal(r.message, `port ${port} is in use by another program`);
  assert.equal(existsSync(join(dir, 'pids.json')), false);
  assert.deepEqual(said, []);
  other.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a failed on stops the supervisor it started', async () => {
  const root = tmp(), dir = join(root, 'data'), port = await freePort();
  mkdirSync(join(root, 'src'), { recursive: true });
  // A supervisor that never brings a server up, and is too slow to have written pids.json when `on` gives up.
  writeFileSync(join(root, 'src', 'supervise.mjs'), 'setInterval(() => {}, 1000);');
  const said = [];
  const r = await turnOn({ root, dataDir: dir, port, timeoutMs: 1500, print: t => said.push(t) });
  assert.equal(r.ok, false);
  assert.match(r.message, /did not answer \/status within 2 s; stopped what this start began \(supervisor\)/);
  const pid = Number(/pid (\d+)/.exec(said.find(t => /supervisor started/.test(t)))[1]);
  assert.equal(await until(() => !alive(pid), 3000), true, 'the supervisor is gone');
  rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('check reports a foreign listener on the port as a FAIL', async () => {
  const dir = tmp(), other = await listen((q, r) => r.end('not homerpc')), lines = [];
  const code = await runCheck({ http: [], ws: [], port: other.address().port, dataDir: dir, print: t => lines.push(t) });
  assert.equal(code, 1);
  assert.ok(lines.includes(`FAIL  server: port ${other.address().port} is in use by another program`), lines.join('\n'));
  other.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
