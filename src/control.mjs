// What `node homerpc.mjs on | off | status` does, with every path passed in so tests can use a temp folder.
import { spawn, execFileSync } from 'node:child_process';
import { openSync, closeSync, mkdirSync, readFileSync, readlinkSync, rmSync, existsSync } from 'node:fs';
import { join, resolve, basename, win32 } from 'node:path';
import net from 'node:net';
import { rotateLog, writeJsonAtomic, writeUntil, DEFAULT_HOURS } from './supervise.mjs';
import { loadUpstreams } from './upstreams.mjs';
import { ROOT } from './paths.mjs';

const sleep = ms => new Promise(r => setTimeout(r, ms));

// The image name behind a pid, lowercased, or null. A pid can be reused, so nothing is killed without this check.
export function imageOf(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    // Linux ps reports the main thread's name, which newer Node versions change ("node-MainThread").
    if (process.platform === 'linux') {
      try { return basename(readlinkSync(`/proc/${pid}/exe`).replace(/ \(deleted\)$/, '')).toLowerCase(); } catch { /* not ours to read: ask ps */ }
    }
    if (process.platform !== 'win32') {
      const name = execFileSync('ps', ['-p', String(pid), '-o', 'comm='], { encoding: 'utf8', timeout: 3000 }).trim();
      return name ? basename(name).toLowerCase() : null;
    }
    const out = execFileSync('tasklist', ['/FI', `PID eq ${pid}`, '/NH', '/FO', 'CSV'], { encoding: 'utf8', windowsHide: true });
    return /^"([^"]+)"/m.exec(out)?.[1]?.toLowerCase() ?? null;
  } catch { return null; }
}

// The command line behind a pid, or null. pids.json goes stale after a crash or reboot and this PC runs many node
// processes, so nothing is killed on its image name alone.
export function commandLineOf(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    if (process.platform === 'linux') return readFileSync(`/proc/${pid}/cmdline`, 'utf8').replaceAll('\0', ' ').trim() || null;
    if (process.platform !== 'win32') return execFileSync('ps', ['-ww', '-p', String(pid), '-o', 'command='],
      { encoding: 'utf8', timeout: 3000 }).trim() || null;
    const out = execFileSync('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', `(Get-CimInstance Win32_Process -Filter "ProcessId=${pid}").CommandLine`], { encoding: 'utf8', windowsHide: true, timeout: 20_000 });
    return out.trim() || null;
  } catch { return null; }
}
export function runs(cmd, path) {
  if (!cmd) return false;
  const windows = process.platform === 'win32' || /^[a-z]:[\\/]/i.test(path);
  const norm = p => windows ? p.replaceAll('/', '\\').toLowerCase() : p;
  const target = norm(windows ? win32.resolve(path) : resolve(path));
  const line = norm(cmd), i = line.indexOf(target);
  return i >= 0 && (i === 0 || /[\s"']/.test(line[i - 1])) && (!line[i + target.length] || /[\s"']/.test(line[i + target.length]));
}

export function readPids(dataDir) {
  try { return JSON.parse(readFileSync(join(dataDir, 'pids.json'), 'utf8')); } catch { return {}; }
}
const readNumber = f => (existsSync(f) ? Number(readFileSync(f, 'utf8')) || null : null);

// Only homerpc's own answer counts as on: any program on the port can return some JSON.
export async function getStatus(port, timeoutMs = 2000) {
  try {
    const s = await (await fetch(`http://127.0.0.1:${port}/status`, { signal: AbortSignal.timeout(timeoutMs) })).json();
    return s?.ok === true && typeof s.pid === 'number' ? s : null;
  } catch { return null; }
}

// Something accepts connections on the port.
export function listening(port, timeoutMs = 1000) {
  return new Promise(resolve => {
    const sock = net.connect({ host: '127.0.0.1', port });
    const done = v => { sock.destroy(); resolve(v); };
    sock.setTimeout(timeoutMs, () => done(false));
    sock.once('connect', () => done(true));
    sock.once('error', () => done(false));
  });
}

// A listener that is not homerpc: the server would crash-loop on it.
export async function foreignListener(port) {
  return !(await getStatus(port)) && await listening(port);
}

// cloudflared's metrics server answers /ready with { readyConnections }.
export async function readyConnections(metricsPort) {
  try {
    const r = await fetch(`http://127.0.0.1:${metricsPort}/ready`, { signal: AbortSignal.timeout(2000) });
    return Number((await r.json()).readyConnections) || 0;
  } catch { return null; }
}

// Waits for /status and, with a tunnel, for at least one ready connection. Returns { ok, server, tunnel, message }.
export async function waitReady({ port, tunnel, metricsPort = port + 1, timeoutMs = 30_000, stepMs = 250 }) {
  const deadline = Date.now() + timeoutMs;
  let server = null, ready = null;
  while (Date.now() < deadline) {
    server = server || await getStatus(port);
    if (server && !tunnel) return { ok: true, server };
    if (server) { ready = await readyConnections(metricsPort); if (ready > 0) return { ok: true, server, tunnel: ready }; }
    await sleep(stepMs);
  }
  const secs = Math.round(timeoutMs / 1000);
  if (!server) return { ok: false, message: `the server did not answer /status within ${secs} s` };
  return { ok: false, server, message: `the tunnel had no ready connection within ${secs} s (metrics ${ready === null ? 'not answering' : `report ${ready}`})` };
}

export function tunnelStatus({ dataDir, port, image = imageOf }) {
  const configured = existsSync(join(dataDir, 'cloudflared.yml'));
  const pid = readPids(dataDir).cloudflared;
  return { configured, running: !!pid && ['cloudflared', 'cloudflared.exe'].includes(image(pid)), pid: pid || null, metricsPort: port + 1 };
}

// Starts the supervisor detached, with an end `hours` from now. Already on: nothing restarts, the end moves to now plus
// `hours`; Infinity means no end. Returns waitReady's answer plus offAt (ms).
export async function turnOn({ root, dataDir, port, hours = DEFAULT_HOURS, env = process.env, commandLine = commandLineOf, timeoutMs = 30_000, print = console.log, offOptions = {}, now = Date.now }) {
  const tunnel = existsSync(join(dataDir, 'cloudflared.yml'));
  try { loadUpstreams(dataDir); } catch (e) { return { ok: false, message: e.message }; }   // a bad file fails here, not in a restart loop
  const pids = readPids(dataDir);
  const offAt = now() + hours * 3_600_000;
  let started = null;
  if (await getStatus(port)) { mkdirSync(dataDir, { recursive: true }); writeUntil(dataDir, offAt, hours); print(`already on: http://127.0.0.1:${port}; the end moved, nothing restarted`); }
  else if (pids.supervisor && runs(commandLine(pids.supervisor), join(root, 'src', 'supervise.mjs'))) { writeUntil(dataDir, offAt, hours); print(`supervisor ${pids.supervisor} is running, end moved, waiting for the server`); }
  else if (await foreignListener(port)) return { ok: false, message: `port ${port} is in use by another program` };
  else {
    mkdirSync(dataDir, { recursive: true, mode: 0o700 });
    // Before the supervisor starts, so it reads this end and not its default.
    writeUntil(dataDir, offAt, hours);
    const log = join(dataDir, 'homerpc.log');
    rotateLog(log); rotateLog(join(dataDir, 'cloudflared.log'));
    const out = openSync(log, 'a');
    const child = spawn(process.execPath, ['--no-warnings', join(root, 'src', 'supervise.mjs')], { detached: true, stdio: ['ignore', out, out], windowsHide: true, cwd: root, env: { ...env, HOMERPC_DATA: dataDir, HOMERPC_PORT: String(port) } });
    closeSync(out);
    child.unref();
    started = child.pid;
    print(`supervisor started (pid ${child.pid})`);
  }
  const r = await waitReady({ port, tunnel, timeoutMs });
  // Never leave a half-started homerpc behind: a tunnel without its server is the one thing that must not run.
  if (!r.ok && started) {
    // A slow start may not have written pids.json yet; the pid this call spawned is known either way.
    if (!readPids(dataDir).supervisor) writeJsonAtomic(join(dataDir, 'pids.json'), { supervisor: started, server: null, cloudflared: null });
    const killed = await turnOff({ ...offOptions, root, dataDir, port, print });
    r.message += `; stopped what this start began (${killed.join(', ') || 'nothing was left running'})`;
  }
  return { ...r, offAt, hours };
}

// Supervisor first, so nothing is restarted behind us, then cloudflared, then the server.
// Each pid is killed only when its command line names this root's script, or for cloudflared this data folder's config.
// The supervisor writes down the root it runs from: an npm update or another copy can move it, off must still work.
export async function turnOff({ root = ROOT, dataDir, port, commandLine = commandLineOf, kill = pid => process.kill(pid), print = console.log }) {
  const pids = readPids(dataDir), killed = [];
  if (typeof pids.root === 'string') root = pids.root;
  const stop = (name, pid, path) => {
    if (!pid) return;
    const cmd = commandLine(pid);
    if (!cmd) return;   // gone
    if (!runs(cmd, path)) return print(`${name} pid ${pid} is another program now, left alone`);
    try { kill(pid); killed.push(name); } catch { /* exited meanwhile */ }
  };
  const yml = join(dataDir, 'cloudflared.yml');
  stop('supervisor', pids.supervisor, join(root, 'src', 'supervise.mjs'));
  stop('cloudflared', pids.cloudflared, yml);
  stop('cloudflared', readNumber(join(dataDir, 'cloudflared.pid')), yml);   // started by an older homerpc
  const s = await getStatus(port);
  stop('server', s?.pid ?? pids.server ?? readNumber(join(dataDir, 'homerpc.pid')), join(root, 'src', 'server.mjs'));
  for (let i = 0; i < 20 && await getStatus(port, 500); i++) await sleep(250);
  // A server that still answers was not stopped (say its command line could not be read): keep its pids for next time.
  const left = await getStatus(port, 500);
  if (left) {
    print(`still running, pid ${left.pid}`);
    killed.stillRunning = left.pid;
    return killed;
  }
  for (const f of ['pids.json', 'cloudflared.pid', 'homerpc.pid', 'until.json']) rmSync(join(dataDir, f), { force: true });
  return killed;
}
