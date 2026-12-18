// Review 2, R2: off kills a pid only when its command line is ours. Real processes, real kill.
import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { writeFileSync, mkdirSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { turnOff, commandLineOf, runs } from '../src/control.mjs';
import { until, tmp, sleep } from './helpers.mjs';

const freePort = () => new Promise(r => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };

test('a command line matches a path whatever its slashes and case', () => {
  const cmd = String.raw`"C:\Program Files\nodejs\node.exe" --no-warnings C:\Example\homerpc\src\supervise.mjs`;
  assert.equal(runs(cmd, 'c:/example/homerpc/src/supervise.mjs'), true);
  assert.equal(runs(cmd, 'C:/Example/homerpc/src/server.mjs'), false);
  assert.equal(runs(cmd, 'C:/Example/other/src/supervise.mjs'), false);
  assert.equal(runs(null, 'C:/x'), false);
});

test('an unrelated node process whose pid sits in a stale pids.json survives off', { timeout: 60_000 }, async () => {
  const dir = tmp(), bystander = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' });
  try {
    await sleep(300);
    assert.match(commandLineOf(bystander.pid), /setInterval/);
    writeFileSync(join(dir, 'pids.json'), JSON.stringify({ supervisor: bystander.pid, server: bystander.pid, cloudflared: bystander.pid }));
    const said = [];
    const killed = await turnOff({ dataDir: dir, port: await freePort(), print: t => said.push(t) });
    assert.deepEqual(killed, []);
    await sleep(200);
    assert.equal(alive(bystander.pid), true, 'the bystander is still running');
    assert.equal(said.filter(t => /is another program now, left alone/.test(t)).length, 3);
  } finally { bystander.kill(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); }
});

test('our own supervisor, found by its command line, is stopped', { timeout: 60_000 }, async () => {
  const root = tmp(), dir = join(root, 'data');
  mkdirSync(join(root, 'src'), { recursive: true }); mkdirSync(dir);
  writeFileSync(join(root, 'src', 'supervise.mjs'), 'setInterval(() => {}, 1000);');
  const sup = spawn(process.execPath, ['--no-warnings', join(root, 'src', 'supervise.mjs')], { stdio: 'ignore' });
  try {
    await sleep(300);
    writeFileSync(join(dir, 'pids.json'), JSON.stringify({ supervisor: sup.pid, server: null, cloudflared: null }));
    const killed = await turnOff({ root, dataDir: dir, port: await freePort(), print: () => {} });
    assert.deepEqual(killed, ['supervisor']);
    assert.equal(await until(() => !alive(sup.pid), 3000), true);
  } finally { sup.kill(); rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); }
});
