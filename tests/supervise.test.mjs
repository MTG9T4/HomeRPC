// Item 7: supervisor, tunnel readiness, on/off, status, logs. Fake children only: no real cloudflared, never port 8899.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { writeFileSync, readFileSync, existsSync, rmSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { supervise, rotateLog } from '../src/supervise.mjs';
import { waitReady, turnOn, turnOff, tunnelStatus, imageOf, readPids, getStatus } from '../src/control.mjs';
import { start } from '../src/server.mjs';
import { fakeRpc, fakeChain, connect, until, up, tmp, sleep } from './helpers.mjs';

const ROOT = join(import.meta.dirname, '..');
const freePort = () => new Promise(r => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };

test('a log over the limit is renamed to .1 at start, replacing an older one', () => {
  const dir = tmp(), f = join(dir, 'homerpc.log');
  writeFileSync(`${f}.1`, 'older');
  writeFileSync(f, Buffer.alloc(2048, 'x'));
  assert.equal(rotateLog(f, 4096), false, 'small enough: left alone');
  assert.equal(rotateLog(f, 1024), true);
  assert.equal(existsSync(f), false);
  assert.equal(statSync(`${f}.1`).size, 2048);
  assert.equal(rotateLog(join(dir, 'missing.log'), 1), false);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('the supervisor restarts a server that exits, with a doubling backoff, and writes pids.json', async () => {
  const dir = tmp(), starts = join(dir, 'starts.txt');
  writeFileSync(join(dir, 'server.mjs'), `import { appendFileSync } from 'node:fs'; appendFileSync(${JSON.stringify(starts)}, Date.now() + '\\n'); setTimeout(() => process.exit(3), 50);`);
  // No cloudflared here: since review 2 it only starts behind a healthy server, see tunnelgate.test.mjs.
  const lines = [];
  const sup = supervise({
    dataDir: dir,
    server: [process.execPath, join(dir, 'server.mjs')],
    logs: { server: join(dir, 'homerpc.log') },
    minBackoffMs: 100, maxBackoffMs: 400, resetAfterMs: 60_000, log: t => lines.push(t),
  });
  await until(() => existsSync(starts) && readFileSync(starts,'utf8').trim().split('\n').length >= 5, 8000);
  const at = readFileSync(starts, 'utf8').trim().split('\n').map(Number);
  const gaps = at.slice(1).map((t, i) => t - at[i]);
  // Wall-clock gaps also hold each child's start-up, which a loaded machine stretches by a second or more, so they only
  // bound the backoff from below; the backoff values themselves are checked in the log lines below.
  [100, 200, 400, 400].forEach((ms, i) => assert.ok(gaps[i] >= ms, `restart ${i + 1} came after its backoff: ${gaps}`));
  assert.ok(lines.some(l => /^server exited \(code 3\) after \d+ s, restart 1 in 100 ms$/.test(l)), lines.join('\n'));
  assert.ok(lines.some(l => /restart 3 in 400 ms/.test(l)), 'doubling to the cap');
  const pids = JSON.parse(readFileSync(join(dir, 'pids.json'), 'utf8'));
  assert.equal(pids.supervisor, process.pid);
  assert.equal(pids.cloudflared, null);
  sup.stop();
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('the backoff resets after a run that lasted resetAfterMs', async () => {
  const dir = tmp();
  writeFileSync(join(dir, 'server.mjs'), 'setTimeout(() => process.exit(1), 300);');
  const lines = [];
  const sup = supervise({ dataDir: dir, server: [process.execPath, join(dir, 'server.mjs')], minBackoffMs: 50, maxBackoffMs: 1000, resetAfterMs: 200, log: t => lines.push(t) });
  await until(() => lines.filter(l => /restart/.test(l)).length >= 3, 6000);
  assert.ok(lines.filter(l => /restart/.test(l)).every(l => /in 50 ms$/.test(l)), lines.join('\n'));
  sup.stop();
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a child that cannot start is retried, not fatal', async () => {
  const dir = tmp(), lines = [];
  const sup = supervise({ dataDir: dir, server: [join(dir, 'no-such-binary.exe')], minBackoffMs: 50, log: t => lines.push(t) });
  await until(() => lines.filter(l => /failed to start \(ENOENT\)/.test(l)).length >= 2, 3000);
  assert.ok(lines.filter(l => /failed to start/.test(l)).length >= 2);
  sup.stop();
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('waitReady waits for /status and then for a ready tunnel connection, and gives up clearly', async () => {
  let ready = 0;
  const status = http.createServer((q, r) => r.end(JSON.stringify({ ok: true, pid: 1 })));
  const metrics = http.createServer((q, r) => { r.writeHead(ready ? 200 : 503); r.end(JSON.stringify({ status: ready ? 200 : 503, readyConnections: ready })); });
  await Promise.all([new Promise(r => status.listen(0, '127.0.0.1', r)), new Promise(r => metrics.listen(0, '127.0.0.1', r))]);
  const port = status.address().port, metricsPort = metrics.address().port;
  setTimeout(() => { ready = 2; }, 300);
  const ok = await waitReady({ port, tunnel: true, metricsPort, timeoutMs: 3000, stepMs: 50 });
  assert.equal(ok.ok, true);
  assert.equal(ok.tunnel, 2);
  ready = 0;
  const no = await waitReady({ port, tunnel: true, metricsPort, timeoutMs: 300, stepMs: 50 });
  assert.equal(no.ok, false);
  assert.match(no.message, /tunnel had no ready connection within 0 s \(metrics report 0\)/);
  status.close(); metrics.close();
  const down = await waitReady({ port, tunnel: false, timeoutMs: 300, stepMs: 50 });
  assert.match(down.message, /server did not answer \/status/);
});

test('off stops the supervisor first, then cloudflared, then the server, and only matching command lines', async () => {
  const dir = tmp(), root = join(dir, 'root');
  writeFileSync(join(dir, 'pids.json'), JSON.stringify({ supervisor: 11, server: 22, cloudflared: 33 }));
  writeFileSync(join(dir, 'cloudflared.pid'), '44');
  const cmds = {
    11: `node --no-warnings "${join(root, 'src', 'supervise.mjs')}"`,
    22: `node --no-warnings "${join(root, 'src', 'server.mjs')}"`,
    33: `cloudflared.exe tunnel --no-autoupdate --metrics 127.0.0.1:8900 --config ${join(dir, 'cloudflared.yml')} run`,
    44: 'notepad.exe',
  }, order = [], said = [];
  const killed = await turnOff({ root, dataDir: dir, port: await freePort(), commandLine: pid => cmds[pid] ?? null, kill: pid => order.push(pid), print: t => said.push(t) });
  assert.deepEqual(order, [11, 33, 22]);
  assert.deepEqual(killed, ['supervisor', 'cloudflared', 'server']);
  assert.ok(said.some(t => /cloudflared pid 44 is another program now, left alone/.test(t)));
  assert.equal(existsSync(join(dir, 'pids.json')), false);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('the image check sees node.exe for a node process and nothing for a dead pid', () => {
  assert.equal(imageOf(process.pid), process.platform === 'win32' ? 'node.exe' : 'node');
  assert.equal(imageOf(0), null);
});

test('status has a tunnel block and never the token', () => {
  const dir = tmp(), token = 'T0KEN'.repeat(9);
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: 'rpc.example.com', token }));
  writeFileSync(join(dir, 'cloudflared.yml'), 'tunnel: x\n');
  writeFileSync(join(dir, 'pids.json'), JSON.stringify({ cloudflared: 99 }));
  const t = tunnelStatus({ dataDir: dir, port: 7000, image: () => 'cloudflared.exe' });
  assert.deepEqual(t, { configured: true, running: true, pid: 99, metricsPort: 7001 });
  assert.equal(JSON.stringify(t).includes(token), false);
  assert.equal(tunnelStatus({ dataDir: dir, port: 7000, image: () => 'node.exe' }).running, false);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

// The real supervisor and server, offline: a temp data dir with no tunnel, a free port, and CLOUDFLARED pointing
// nowhere in case anything looked for a tunnel anyway.
test('on starts the supervisor detached and waits for the server; off stops both', { timeout: 60_000 }, async () => {
  const dir = tmp(), port = await freePort();
  assert.notEqual(port, 8899);
  const env = { ...process.env, CLOUDFLARED: join(dir, 'no-cloudflared.exe') };
  let pids = {};
  try {
    const said = [];
    const r = await turnOn({ root: ROOT, dataDir: dir, port, env, timeoutMs: 20_000, print: t => said.push(t) });
    assert.equal(r.ok, true, r.message);
    pids = readPids(dir);
    assert.ok(pids.supervisor && pids.server, JSON.stringify(pids));
    assert.equal(pids.cloudflared, null);
    assert.equal(r.server.pid, pids.server);
    assert.equal(imageOf(pids.supervisor), process.platform === 'win32' ? 'node.exe' : 'node');
    // The supervisor restarts a server that dies.
    process.kill(pids.server);
    // One read per look: two reads in one condition could straddle the supervisor's rewrite of pids.json (old pid, then
    // null) and say "restarted" with no new server at all.
    const second = await until(() => { const p = readPids(dir).server; return p && p !== pids.server ? p : null; }, 10_000);
    assert.ok(second, 'a new server pid in pids.json');
    let back = null;
    for (let i = 0; i < 40 && !back; i++) { back = await getStatus(port); if (!back) await sleep(250); }
    assert.equal(back?.pid, second, 'the restarted server answers');
    const killed = await turnOff({ dataDir: dir, port });
    // On Windows libuv puts the supervisor's children in a kill-on-close job, so the server usually dies with it and
    // there is nothing left to kill by the time off gets to it.
    assert.equal(killed[0], 'supervisor');
    assert.ok(killed.every(k => k === 'supervisor' || k === 'server'), killed.join());
    assert.equal(await getStatus(port), null);
    await sleep(300);
    assert.equal(alive(pids.supervisor), false);
    assert.equal(alive(second), false);
    assert.match(readFileSync(join(dir, 'homerpc.log'), 'utf8'), /server exited .* restart 1 in 1000 ms/);
  } finally {
    for (const p of [pids.supervisor, pids.server, readPids(dir).server]) if (p && alive(p)) try { process.kill(p); } catch { /* gone */ }
    await sleep(200);
    rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  }
});

test('the server logs socket closes, repair failures and a line for a rate-limited minute', async () => {
  const c = await fakeChain(), dir = tmp(), lines = [];
  let limit = false;
  const limited = await fakeRpc(m => (limit ? { status: 429, body: { error: { code: 429, message: 'Too many requests' } } } : { result: 1 }));
  const s = await start({ port: 0, upstreams: [up('a', c.rpc.url), { ...up('b', limited.url), history: false }], wsUrl: c.url, dataDir: dir, hubOptions: { sweepMs: 100_000, settleMs: 0, tickMs: 100 }, poolOptions: { maxWaitMs: 200 }, log: t => lines.push(t), rateLogMs: 300 });
  const a = await connect(s.port);
  const real = s.gateway.signatures;
  let fails = 1;
  s.gateway.signatures = (...x) => { if (fails-- > 0) throw new Error('reset'); return real(...x); };
  await a.send(1, 'logsSubscribe', [{ mentions: ['COIN'] }, {}]);
  await until(() => lines.some(l => /baseline failed for COIN: reset/.test(l)));
  c.cut();
  await until(() => lines.some(l => /light socket closed, reconnecting/.test(l)));
  await until(() => lines.some(l => /light socket reconnected/.test(l)));
  limit = true;
  s.pool.upstreams[0].coolUntil.set('*', Date.now() + 60_000);
  await s.gateway.rpc('getBalance', ['x']).catch(() => {});
  assert.equal(await until(() => lines.some(l => /rate limited in the last minute: 1 upstream 429s/.test(l)), 2000), true, lines.join('\n'));
  // The hub's own passes against the cooled upstream can add a busy line; let them stop first.
  a.ws.close();
  limit = false;
  s.pool.upstreams[0].coolUntil.clear();
  await sleep(700);
  const n = lines.filter(l => /rate limited/.test(l)).length;
  await sleep(700);
  assert.equal(lines.filter(l => /rate limited/.test(l)).length, n, 'quiet minutes log nothing');
  assert.ok(lines.every(l => !l.includes('127.0.0.1')), 'upstreams are named, never by URL');
  a.ws.close();
  await s.stop(); c.close(); limited.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
