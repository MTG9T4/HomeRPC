// Review 3, T5: off says when something is still running, CLI errors are one line, no ExperimentalWarning noise.
// CLI runs use a temp HOMERPC_DATA with no tunnel and a fake server on a spare port. Assertion messages never echo
// the CLI's stdout.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { spawn, spawnSync } from 'node:child_process';
import { writeFileSync, existsSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { turnOff } from '../src/control.mjs';
import { tmp, sleep } from './helpers.mjs';

const ROOT = join(import.meta.dirname, '..');
const cli = (args, env) => spawnSync(process.execPath, [join(ROOT, 'homerpc.mjs'), ...args], { encoding: 'utf8', timeout: 60_000, env: { ...process.env, ...env } });
// Async, for runs that need a fake server in this process to keep answering.
const cliAsync = (args, env) => new Promise(resolve => {
  const p = spawn(process.execPath, [join(ROOT, 'homerpc.mjs'), ...args], { env: { ...process.env, ...env } });
  let stdout = '', stderr = '';
  p.stdout.on('data', d => { stdout += d; }); p.stderr.on('data', d => { stderr += d; });
  p.on('close', status => resolve({ status, stdout, stderr }));
});
const fakeStatus = async pid => { const srv = http.createServer((q, r) => r.end(JSON.stringify({ ok: true, pid }))); await new Promise(r => srv.listen(0, '127.0.0.1', r)); return srv; };

test('turnOff says when the server still answers, keeps pids.json, and reports the pid', async () => {
  const dir = tmp(), srv = await fakeStatus(4242), said = [];
  writeFileSync(join(dir, 'pids.json'), JSON.stringify({ supervisor: null, server: 4242, cloudflared: null }));
  const killed = await turnOff({ dataDir: dir, port: srv.address().port, commandLine: () => null, kill: () => assert.fail('nothing to kill'), print: t => said.push(t) });
  assert.equal(killed.stillRunning, 4242);
  assert.ok(said.includes('still running, pid 4242'));
  assert.equal(existsSync(join(dir, 'pids.json')), true);
  srv.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('off exits 1 when the server is still running', { timeout: 60_000 }, async () => {
  const dir = tmp(), bystander = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' });
  await sleep(300);
  const srv = await fakeStatus(bystander.pid);   // answers like homerpc, but the pid is not ours: off leaves it alone
  try {
    const r = await cliAsync(['off'], { HOMERPC_DATA: dir, HOMERPC_PORT: String(srv.address().port) });
    assert.equal(r.status, 1);
    assert.match(r.stdout, new RegExp(`still running, pid ${bystander.pid}`), 'says what is left');
    assert.doesNotMatch(r.stdout, /already off/, 'not reported as off');
  } finally { srv.close(); bystander.kill(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); }
});

test('a CLI error is one line on stderr, no stack, exit 1', () => {
  const dir = tmp();
  const r = cli(['secret-url'], { HOMERPC_DATA: dir, HOMERPC_PORT: '1' });
  assert.equal(r.status, 1);
  assert.equal(r.stdout.length, 0, 'nothing on stdout');
  assert.equal(r.stderr.trim(), 'homerpc secret-url: no tunnel set up: run node homerpc.mjs tunnel-init <hostname> first');
  writeFileSync(join(dir, 'upstreams.json'), '{ "htpp": [] }');
  const c = cli(['check'], { HOMERPC_DATA: dir, HOMERPC_PORT: '1' });
  assert.equal(c.status, 1);
  assert.equal(c.stderr.trim(), 'homerpc check: upstreams.json: unknown field "htpp"');
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('the CLI drops ExperimentalWarning lines and keeps other warnings', () => {
  const quiet = pathToFileURL(join(ROOT, 'src', 'quiet.mjs')).href;
  const r = spawnSync(process.execPath, ['--input-type=module', '-e', `import ${JSON.stringify(quiet)}; process.emitWarning('shiny', 'ExperimentalWarning'); process.emitWarning('old', 'DeprecationWarning');`], { encoding: 'utf8' });
  assert.equal(r.status, 0);
  assert.doesNotMatch(r.stderr, /Experimental|shiny/);
  assert.equal(r.stderr.trim(), 'DeprecationWarning: old');
});
