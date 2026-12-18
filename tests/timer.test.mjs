// Auto-off timer, T-1: every run has an end in data/until.json; the supervisor turns itself off there. Stand-in
// children only (no real cloudflared), temp data folders and free ports, never 8899.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { writeFileSync, readFileSync, existsSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { supervise, parseHours, readUntil, writeUntil, offTimer, untilFile } from '../src/supervise.mjs';
import { turnOn, turnOff, readPids, getStatus } from '../src/control.mjs';
import { until, tmp, sleep } from './helpers.mjs';

const ROOT = join(import.meta.dirname, '..');
const freePort = () => new Promise(r => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };
const cli = (args, env) => new Promise(resolve => {
  const p = spawn(process.execPath, [join(ROOT, 'homerpc.mjs'), ...args], { env: { ...process.env, ...env } });
  let stdout = '', stderr = '';
  p.stdout.on('data', d => { stdout += d; }); p.stderr.on('data', d => { stderr += d; });
  p.on('close', status => resolve({ status, stdout, stderr }));
});

// A stand-in server that answers /status with its own pid, so the supervisor counts it healthy and starts the tunnel.
function standInServer(dir, port) {
  const f = join(dir, 'server.mjs');
  writeFileSync(f, `import http from 'node:http'; http.createServer((q, r) => r.end(JSON.stringify({ ok: true, pid: process.pid }))).listen(${port}, '127.0.0.1');`);
  return [process.execPath, f];
}
function standInTunnel(dir) {
  const f = join(dir, 'tunnel.mjs'), starts = join(dir, 'tunnel-starts.txt');
  writeFileSync(f, `import { appendFileSync } from 'node:fs'; appendFileSync(${JSON.stringify(starts)}, process.pid + '\\n'); setInterval(() => {}, 1000);`);
  return { cmd: [process.execPath, f], pids: () => (existsSync(starts) ? readFileSync(starts, 'utf8').split('\n').filter(Boolean).map(Number) : []) };   // the file can exist before its line
}

test('hours: 12 by default, 0.1 to 72, anything else is an error', () => {
  assert.equal(parseHours(undefined), 12);
  assert.equal(parseHours('0.1'), 0.1);
  assert.equal(parseHours('72'), 72);
  assert.equal(parseHours('6.5'), 6.5);
  for (const bad of ['0', '0.05', '73', 'abc', '', '-1', 'Infinity', '12h']) assert.throws(() => parseHours(bad), /hours must be a number from 0\.1 to 72/, bad);
});

test('at its end the supervisor stops cloudflared, then the server, removes its files, logs one line and exits 0', { timeout: 30_000 }, async () => {
  const dir = tmp(), port = await freePort(), t = standInTunnel(dir), lines = [];
  writeUntil(dir, Date.now() + 120_000, 0.001);
  let exited = null;
  const sup = supervise({ dataDir: dir, port, server: standInServer(dir, port), cloudflared: t.cmd, healthMs: 100, untilCheckMs: 100, exit: c => { exited = c; }, log: l => lines.push(l) });
  try {
    assert.equal(await until(() => t.pids().length === 1, 20_000), true, 'the tunnel started behind a healthy server');
    const serverPid = sup.children.server.pid, tunnelPid = t.pids()[0];
    assert.ok(existsSync(join(dir, 'pids.json')));
    // The end comes only now that both children run: a fixed 2.5 s from the start lost that race on a loaded machine.
    writeUntil(dir, Date.now() + 200, 0.001);
    assert.equal(await until(() => exited !== null, 20_000), true, lines.join('\n'));
    assert.equal(exited, 0);
    const order = lines.filter(l => /stopped \(pid/.test(l));
    assert.deepEqual(order, [`cloudflared stopped (pid ${tunnelPid})`, `server stopped (pid ${serverPid})`], 'cloudflared first');
    assert.ok(lines.some(l => /^turned itself off after 0\.0 h$/.test(l)), lines.join('\n'));
    assert.equal(alive(tunnelPid), false);
    assert.equal(alive(serverPid), false);
    for (const f of ['pids.json', 'until.json']) assert.equal(existsSync(join(dir, f)), false, f);
    await sleep(300);
    assert.equal(t.pids().length, 1, 'nothing was restarted after');
  } finally { sup.stop(); await sleep(200); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); }
});

test('the supervisor follows an end the CLI moves while it runs, and keeps it when the file goes missing', { timeout: 30_000 }, async () => {
  const dir = tmp(), lines = [];
  writeFileSync(join(dir, 'server.mjs'), 'setInterval(() => {}, 1000);');
  writeUntil(dir, Date.now() + 4_000, 0.001);
  let exited = null;
  const sup = supervise({ dataDir: dir, server: [process.execPath, join(dir, 'server.mjs')], untilCheckMs: 100, exit: c => { exited = c; }, log: l => lines.push(l) });
  try {
    await sleep(300);
    const later = Date.now() + 120_000;
    writeUntil(dir, later, 1);
    assert.equal(await until(() => sup.offAt === later, 3_000), true, 'picked up the new end');
    rmSync(untilFile(dir));
    // A missing file later keeps the last end; well past the first end nothing has happened.
    await sleep(4_500);
    assert.equal(exited, null, lines.join('\n'));
    assert.equal(sup.offAt, later);
    assert.ok(lines.some(l => /^end moved to /.test(l)));
  } finally { sup.stop(); await sleep(200); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); }
});

test('a missing or broken until.json gives the supervisor 12 h from its own start, written down and logged', async () => {
  for (const content of [null, '{ broken', JSON.stringify({ offAt: 'not a date' })]) {
    const dir = tmp(), lines = [];
    writeFileSync(join(dir, 'server.mjs'), 'setInterval(() => {}, 1000);');
    if (content !== null) writeFileSync(untilFile(dir), content);
    const t0 = Date.now();
    const sup = supervise({ dataDir: dir, server: [process.execPath, join(dir, 'server.mjs')], log: l => lines.push(l) });
    try {
      const end = readUntil(dir);
      assert.ok(end >= t0 + 12 * 3_600_000 - 1_000 && end <= Date.now() + 12 * 3_600_000, `end ${end}`);
      assert.equal(sup.offAt, end);
      assert.ok(lines.some(l => /^no readable until\.json, turning off 12 h from this start/.test(l)), lines.join('\n'));
    } finally { sup.stop(); await sleep(200); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); }
  }
});

test('status shows offAt and hoursLeft, and a note under 15 minutes', () => {
  const dir = tmp(), now = Date.now();
  assert.deepEqual(offTimer(dir, now), {}, 'off: nothing');
  writeUntil(dir, now + 2 * 3_600_000, 2);
  assert.deepEqual(offTimer(dir, now), { offAt: new Date(now + 2 * 3_600_000).toISOString(), hoursLeft: 2 });
  writeUntil(dir, now + 10 * 60_000, 2);
  const soon = offTimer(dir, now);
  assert.equal(soon.hoursLeft, 0.17);
  assert.match(soon.note, /^turns itself off in 10 min; run node homerpc\.mjs on \[hours\] to extend$/);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('CLI: hours out of range or not a number is one line and exit 1, with nothing started', async () => {
  const dir = tmp(), port = String(await freePort());
  for (const bad of ['0', '100', 'soon']) {
    const r = await cli(['on', bad], { HOMERPC_DATA: dir, HOMERPC_PORT: port });
    assert.equal(r.status, 1, bad);
    assert.equal(r.stdout, '');
    assert.match(r.stderr, /^homerpc on: hours must be a number from 0\.1 to 72, not "[^"]*"\n$/);
  }
  assert.equal(existsSync(join(dir, 'pids.json')), false);
  assert.equal(existsSync(untilFile(dir)), false);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('CLI status shows the end and the note', async () => {
  const dir = tmp(), port = String(await freePort());
  writeUntil(dir, Date.now() + 5 * 60_000, 1);
  const r = await cli(['status'], { HOMERPC_DATA: dir, HOMERPC_PORT: port });
  assert.equal(r.status, 0, r.stderr);
  const s = JSON.parse(r.stdout);
  assert.equal(s.on, false);
  assert.equal(typeof s.offAt, 'string');
  assert.ok(s.hoursLeft > 0 && s.hoursLeft < 0.1);
  assert.match(s.note, /turns itself off in [45] min/);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

// The real supervisor process: it reads until.json every 30 s, so this waits up to about half a minute.
test('the real supervisor turns itself off at the end it reads, and its process exits', { timeout: 90_000 }, async () => {
  const dir = tmp(), port = await freePort();
  const env = { ...process.env, CLOUDFLARED: join(dir, 'no-cloudflared.exe') };
  let pids = {};
  try {
    const r = await turnOn({ root: ROOT, dataDir: dir, port, hours: 2, env, timeoutMs: 20_000, print: () => {} });
    assert.equal(r.ok, true, r.message);
    pids = readPids(dir);
    writeUntil(dir, Date.now() + 1_000, 0.001);   // what `on` does when it moves the end
    assert.equal(await until(() => !alive(pids.supervisor), 60_000), true, 'the supervisor exited');
    assert.equal(await until(() => !alive(pids.server), 5_000), true, 'and its server');
    assert.equal(await getStatus(port), null);
    for (const f of ['pids.json', 'until.json']) assert.equal(existsSync(join(dir, f)), false, f);
    assert.match(readFileSync(join(dir, 'homerpc.log'), 'utf8'), /server stopped \(pid \d+\)[\s\S]*turned itself off after 0\.0 h/);
  } finally {
    for (const p of [pids.supervisor, pids.server]) if (p && alive(p)) try { process.kill(p); } catch { /* gone */ }
    await sleep(200);
    rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  }
});

// The real supervisor and server, offline, as in supervise.test.mjs.
test('on twice moves the end and restarts nothing; off removes until.json', { timeout: 60_000 }, async () => {
  const dir = tmp(), port = await freePort();
  assert.notEqual(port, 8899);
  const env = { ...process.env, CLOUDFLARED: join(dir, 'no-cloudflared.exe') };
  let pids = {};
  try {
    const said = [];
    const t0 = Date.now();
    const first = await turnOn({ root: ROOT, dataDir: dir, port, hours: 2, env, timeoutMs: 20_000, print: t => said.push(t) });
    assert.equal(first.ok, true, first.message);
    assert.ok(Math.abs(readUntil(dir) - (t0 + 2 * 3_600_000)) < 5_000);
    assert.equal(first.offAt, readUntil(dir));
    pids = readPids(dir);
    const second = await turnOn({ root: ROOT, dataDir: dir, port, hours: 5, env, timeoutMs: 20_000, print: t => said.push(t) });
    assert.equal(second.ok, true);
    assert.ok(Math.abs(readUntil(dir) - (Date.now() + 5 * 3_600_000)) < 5_000, 'the end moved to now plus 5 h');
    assert.deepEqual(readPids(dir), pids, 'same supervisor and server');
    assert.equal((await getStatus(port)).pid, pids.server);
    assert.ok(said.some(t => /already on: .*the end moved, nothing restarted/.test(t)), said.join('\n'));
    const killed = await turnOff({ dataDir: dir, port });
    assert.equal(killed[0], 'supervisor');
    assert.equal(existsSync(untilFile(dir)), false);
    assert.equal(await getStatus(port), null);
  } finally {
    for (const p of [pids.supervisor, pids.server]) if (p && alive(p)) try { process.kill(p); } catch { /* gone */ }
    await sleep(200);
    rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  }
});
