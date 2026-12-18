// Install locations, always on and the login start. Files go to temp folders: no test touches the real Startup folder,
// LaunchAgents or systemd, and none logs in.
import test from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, readlinkSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { dataDirOf, hint, install } from '../src/paths.mjs';
import { addStartup, hasStartup, removeStartup, startupFiles, startupText } from '../src/startup.mjs';
import { offTimer, readUntil, supervise, untilFile, writeUntil } from '../src/supervise.mjs';
import { getStatus, readPids, turnOff } from '../src/control.mjs';
import { sleep, tmp, until } from './helpers.mjs';

const ROOT = join(import.meta.dirname, '..');
const clean = dir => rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
const freePort = () => new Promise(r => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
const alive = pid => { try { process.kill(pid, 0); return true; } catch { return false; } };

test('a clone keeps data beside the code, an npm or npx copy in the home folder, and HOMERPC_DATA wins', () => {
  const home = join('/h');
  assert.equal(install('/x/homerpc'), 'clone');
  assert.equal(install('/x/lib/node_modules/homerpc'), 'npm');
  assert.equal(install('C:\\c\\_npx\\ab\\node_modules\\homerpc'), 'npx');
  assert.equal(dataDirOf({ root: '/x/homerpc', env: {}, home }), join('/x/homerpc', 'data'));
  for (const root of ['/x/lib/node_modules/homerpc', '/c/_npx/ab/node_modules/homerpc']) assert.equal(dataDirOf({ root, env: {}, home }), join(home, '.homerpc'));
  const set = tmp();
  assert.equal(dataDirOf({ root: '/x/node_modules/homerpc', env: { HOMERPC_DATA: set }, home }), set);
  clean(set);
  assert.equal(hint('run node homerpc.mjs on', '/x/node_modules/homerpc'), 'run homerpc on');
  assert.equal(hint('run node homerpc.mjs on', '/x/homerpc'), 'run node homerpc.mjs on');
});

test('always on is kept in until.json, shown by status, and ends when a normal end is written', async () => {
  const dir = tmp(), lines = [];
  writeFileSync(join(dir, 'server.mjs'), 'setInterval(() => {}, 1000);');
  writeUntil(dir, Infinity, null);
  assert.equal(readUntil(dir), Infinity);
  assert.deepEqual(offTimer(dir), { always: true });
  let exited = null;
  const sup = supervise({ dataDir: dir, server: [process.execPath, join(dir, 'server.mjs')], untilCheckMs: 50, exit: c => { exited = c; }, log: l => lines.push(l) });
  try {
    await sleep(300);
    assert.equal(sup.offAt, Infinity);
    assert.equal(exited, null);
    assert.ok(lines.includes('turns itself off at never, until it is turned off'), lines.join('\n'));
    writeUntil(dir, Date.now() + 100, 0.1);
    assert.equal(await until(() => exited !== null, 15_000), true, lines.join('\n'));
    assert.equal(existsSync(untilFile(dir)), false);
  } finally { sup.stop(); await sleep(200); clean(dir); }
});

test('each system gets one login entry with the port and folder it was set up with', () => {
  const vars = { HOMERPC_PORT: '9001', HOMERPC_DATA: '/d/50% & $more' };
  const win = startupText({ platform: 'win32', node: 'C:\\Program Files\\nodejs\\node.exe', script: 'C:\\a 100%\\homerpc.mjs', vars });
  assert.match(win, /^@echo off\r\n/);
  assert.ok(win.includes('set "HOMERPC_PORT=9001"\r\n'));
  assert.ok(win.includes('set "HOMERPC_DATA=/d/50%% & $more"\r\n'));
  assert.ok(win.includes('"C:\\Program Files\\nodejs\\node.exe" "C:\\a 100%%\\homerpc.mjs" on --always >nul 2>&1\r\n'));
  const mac = startupText({ platform: 'darwin', node: '/usr/local/bin/node', script: '/u/a&b/homerpc.mjs', vars });
  assert.ok(mac.includes('<string>/u/a&amp;b/homerpc.mjs</string><string>on</string><string>--always</string>'));
  assert.ok(mac.includes('<key>HOMERPC_DATA</key><string>/d/50% &amp; $more</string>'));
  assert.ok(mac.includes('<key>AbandonProcessGroup</key><true/>'), 'launchd must not stop what `on` leaves running');
  const linux = startupText({ platform: 'linux', node: '/usr/bin/node', script: '/u/a $b/homerpc.mjs', vars });
  assert.ok(linux.includes('Environment="HOMERPC_DATA=/d/50%% & $more"\n'));
  assert.ok(linux.includes('ExecStart="/usr/bin/node" "/u/a $$b/homerpc.mjs" on --always\n'));
  assert.ok(linux.includes('ExecStop="/usr/bin/node" "/u/a $$b/homerpc.mjs" off\n'));
  for (const platform of ['win32', 'darwin', 'linux']) assert.throws(() => startupText({ platform, node: 'n', script: 'a"b' }), /quotes or line breaks/);
  assert.throws(() => startupFiles({ platform: 'aix', env: {}, home: '/h' }), /not supported on aix/);
});

test('the login entry is added, found and removed, and adding twice keeps one', () => {
  const home = tmp(), o = { home, env: { APPDATA: join(home, 'Roaming') }, script: join(ROOT, 'homerpc.mjs') };
  assert.equal(hasStartup(o), false);
  assert.equal(removeStartup(o), false);
  const file = addStartup(o);
  assert.equal(addStartup(o), file);
  assert.ok(file.startsWith(home) && hasStartup(o));
  if (process.platform === 'linux') assert.equal(readlinkSync(startupFiles(o)[1]), file);
  assert.equal(removeStartup(o), true);
  for (const f of startupFiles(o)) assert.equal(existsSync(f), false);
  clean(home);
});

// The whole path a login takes: the real CLI, run by the file it wrote, in a temp home and on a free port.
test('always starts it, the login file starts it again, always off and off end it', { timeout: 120_000 }, async () => {
  const home = tmp(), dir = join(home, 'data'), port = await freePort();
  assert.notEqual(port, 8899);
  const env = { ...process.env, HOME: home, USERPROFILE: home, APPDATA: join(home, 'Roaming'), XDG_CONFIG_HOME: join(home, 'cfg'), HOMERPC_DATA: dir, HOMERPC_PORT: String(port), CLOUDFLARED: join(home, 'none') };
  mkdirSync(dir);
  writeFileSync(join(dir, 'upstreams.json'), JSON.stringify({ replaceDefaults: true, http: [{ name: 'none', url: 'http://127.0.0.1:9', rps: 1 }], ws: ['ws://127.0.0.1:9'] }));
  const run = (command, args) => new Promise(resolve => {
    const p = spawn(command, args, { env, windowsHide: true });
    let out = '';
    p.stdout.on('data', d => { out += d; }); p.stderr.on('data', d => { out += d; });
    p.on('close', status => resolve({ status, out }));
  });
  const cli = (...args) => run(process.execPath, [join(ROOT, 'homerpc.mjs'), ...args]);
  const [file] = startupFiles({ env, home });
  try {
    const first = await cli('always');
    assert.equal(first.status, 0, first.out);
    assert.match(first.out, /stays on until/);
    assert.ok(existsSync(file), first.out);
    const status = JSON.parse((await cli('status')).out);
    assert.equal(status.always, true);
    assert.equal(status.startsAtLogin, true);
    assert.match((await cli('off')).out, /starts again at your next login/);
    assert.equal(await getStatus(port), null);
    // No pipes here: cmd.exe would pass them on to the server it leaves running, and the wait would never end.
    if (process.platform === 'win32') await new Promise(r => spawn('cmd.exe', ['/d', '/c', file], { env, stdio: 'ignore', windowsHide: true }).on('exit', r));
    else {
      const text = readFileSync(file, 'utf8');
      assert.ok(text.includes(join(ROOT, 'homerpc.mjs')) && text.includes(String(port)));
      if (process.platform === 'darwin') assert.equal((await run('plutil', ['-lint', file])).status, 0, 'macOS can read the plist');
      await cli('on', '--always');
    }
    assert.ok(await getStatus(port), 'the login file started it');
    const ended = await cli('always', 'off');
    assert.match(ended.out, /no longer starts at login; still on, turns itself off in 12 h/);
    assert.equal(existsSync(file), false);
    const left = readUntil(dir) - Date.now();
    assert.ok(left > 11.9 * 3_600_000 && left <= 12 * 3_600_000);
    assert.doesNotMatch((await cli('off')).out, /next login/);
    assert.equal(await getStatus(port), null);
  } finally {
    const pids = readPids(dir);
    for (const p of [pids.supervisor, pids.server]) if (p && alive(p)) try { process.kill(p); } catch { /* gone */ }
    await sleep(200);
    clean(home);
  }
});

test('off stops a supervisor that another copy of homerpc started, by the root it wrote down', async () => {
  const dir = tmp(), other = join(dir, 'older', 'src', 'supervise.mjs'), killed = [];
  writeFileSync(join(dir, 'pids.json'), JSON.stringify({ root: join(dir, 'older'), supervisor: 4242, server: null, cloudflared: null }));
  const r = await turnOff({ dataDir: dir, port: await freePort(), commandLine: () => `node --no-warnings ${other}`, kill: p => killed.push(p), print: () => {} });
  assert.deepEqual([...r], ['supervisor']);
  assert.deepEqual(killed, [4242]);
  clean(dir);
});
