// Keeps the server and, when a tunnel is set up, cloudflared running. Either one is restarted when it exits, with a
// backoff from 1 s to 30 s that resets once a run lasted 60 s. Started detached by `node homerpc.mjs on`.
import { spawn } from 'node:child_process';
import { openSync, closeSync, writeFileSync, readFileSync, existsSync, statSync, renameSync, rmSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { ROOT, dataDirOf, hint } from './paths.mjs';

export const LOG_MAX = 10 * 2 ** 20;

export function findCloudflared(env = process.env) {
  if (process.platform !== 'win32') return env.CLOUDFLARED || 'cloudflared';
  return env.CLOUDFLARED || [join(env.ProgramFiles || '', 'cloudflared', 'cloudflared.exe'), join(env['ProgramFiles(x86)'] || '', 'cloudflared', 'cloudflared.exe')].find(existsSync) || 'cloudflared';
}

// At start only: a log over LOG_MAX becomes `.1`, replacing an older one.
export function rotateLog(file, max = LOG_MAX) {
  try {
    if (statSync(file).size <= max) return false;
    rmSync(`${file}.1`, { force: true });
    renameSync(file, `${file}.1`);
    return true;
  } catch { return false; }
}

const stamp = () => new Date().toISOString();

// writeFileSync truncates, then writes: another process reading in between gets an empty or partial file. A temp file
// in the same folder renamed over the target is replaced in one step. Windows refuses the rename while another process
// has the target open, so it is retried for up to a second; after that the file is written directly, because a
// supervisor that throws here, inside a child's exit handler, would take everything down.
const pause = ms => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
export function writeJsonAtomic(file, value) {
  const tmp = `${file}.${process.pid}.tmp`, text = JSON.stringify(value);
  writeFileSync(tmp, text);
  for (let i = 0; i < 200; i++) {
    try { renameSync(tmp, file); return true; } catch (e) {
      if (!['EPERM', 'EACCES', 'EBUSY'].includes(e.code)) break;
      pause(5);
    }
  }
  rmSync(tmp, { force: true });
  writeFileSync(file, text);
  return false;
}

// Healthy means our own server answers on the port: another program holding it must never be what the tunnel serves.
export async function serverHealthy(port, pid, timeoutMs = 1500) {
  if (!port || !pid) return false;
  try {
    const s = await (await fetch(`http://127.0.0.1:${port}/status`, { signal: AbortSignal.timeout(timeoutMs) })).json();
    return s?.ok === true && s.pid === pid;
  } catch { return false; }
}

// The end time. homerpc is off unless it is in use: every run has an end, `on [hours]` sets it (12 h by default) and
// `on` again moves it. It lives in data/until.json so the CLI can move it while the supervisor runs, and a supervisor
// restart keeps it. Only `always` runs without an end, kept as Infinity here and { always: true } in the file.
export const DEFAULT_HOURS = 12, MIN_HOURS = 0.1, MAX_HOURS = 72, NOTE_MS = 15 * 60_000;
export function parseHours(arg) {
  if (arg === undefined) return DEFAULT_HOURS;
  const h = Number(arg);
  if (arg === '' || !Number.isFinite(h) || h < MIN_HOURS || h > MAX_HOURS) throw new Error(`hours must be a number from ${MIN_HOURS} to ${MAX_HOURS}, not "${String(arg).slice(0, 20)}"`);
  return h;
}
export const untilFile = dataDir => join(dataDir, 'until.json');
export function writeUntil(dataDir, offAt, hours) { writeJsonAtomic(untilFile(dataDir), offAt === Infinity ? { always: true } : { offAt: new Date(offAt).toISOString(), hours }); }
const endText = t => (t === Infinity ? 'never, until it is turned off' : new Date(t).toISOString());
// The end in ms, Infinity for always on, or null when the file is missing or cannot be read.
export function readUntil(dataDir) {
  try {
    const saved = JSON.parse(readFileSync(untilFile(dataDir), 'utf8'));
    if (saved.always === true) return Infinity;
    const t = Date.parse(saved.offAt);
    return Number.isFinite(t) ? t : null;
  } catch { return null; }
}
// For `status`: offAt (ISO), hoursLeft, and a note under 15 minutes.
export function offTimer(dataDir, now = Date.now()) {
  const t = readUntil(dataDir);
  if (t === null) return {};
  if (t === Infinity) return { always: true };
  const left = t - now;
  return {
    offAt: new Date(t).toISOString(), hoursLeft: Math.max(0, Math.round(left / 36_000) / 100),
    ...(left < NOTE_MS ? { note: hint(`turns itself off in ${Math.max(0, Math.round(left / 60_000))} min; run node homerpc.mjs on [hours] to extend`) } : {}),
  };
}

// server, cloudflared: [command, ...args]; cloudflared null for no tunnel. cloudflared only runs while the server on
// `port` is healthy; after unhealthyMs without health it is stopped, and it starts again once the server is back.
// It reads data/until.json every untilCheckMs. At the end it stops cloudflared, then the server, removes the pid
// files and until.json, logs one line and calls exit(0). With no readable end at start it takes defaultHours from its
// own start and writes that; a file that goes missing later keeps the last end it read. No end only if the file says so.
export function supervise({ dataDir, port = null, server, cloudflared = null, logs = {}, minBackoffMs = 1_000, maxBackoffMs = 30_000, resetAfterMs = 60_000, healthMs = 500, unhealthyMs = 10_000, untilCheckMs = 30_000, defaultHours = DEFAULT_HOURS, exit = () => {}, log = t => console.log(`${stamp()} ${t}`), env = process.env }) {
  const children = { server: null, cloudflared: null };
  const startedAt = Date.now();
  let stopped = false;
  const writePids = () => {
    try { writeJsonAtomic(join(dataDir, 'pids.json'), { root: ROOT, supervisor: process.pid, server: children.server?.pid ?? null, cloudflared: children.cloudflared?.pid ?? null }); } catch (e) { log(`pids.json not written: ${e.code || e.message}`); }
  };
  const keep = (name, [command, ...args], logFile) => {
    let backoff = minBackoffMs, restarts = 0, wanted = false, timer = null;
    const run = () => {
      timer = null;
      if (stopped || !wanted) return;
      const out = logFile ? openSync(logFile, 'a') : 'ignore';
      const child = spawn(command, args, { stdio: ['ignore', out, out], windowsHide: true, env });
      if (typeof out === 'number') closeSync(out);
      const at = Date.now();
      let ended = false;
      children[name] = child;
      writePids();
      const end = what => {
        if (ended) return;
        ended = true;
        if (children[name] === child) children[name] = null;
        if (stopped) return;
        writePids();
        if (!wanted) return log(`${name} stopped`);
        if (Date.now() - at >= resetAfterMs) backoff = minBackoffMs;
        log(`${name} ${what} after ${Math.round((Date.now() - at) / 1000)} s, restart ${++restarts} in ${backoff} ms`);
        timer = setTimeout(run, backoff);
        backoff = Math.min(backoff * 2, maxBackoffMs);
      };
      child.on('exit', (code, signal) => end(`exited (${signal || `code ${code}`})`));
      child.on('error', e => end(`failed to start (${e.code || e.message})`));
    };
    return {
      get running() { return wanted; },
      start() { if (wanted) return; wanted = true; backoff = minBackoffMs; run(); },
      stop() { wanted = false; clearTimeout(timer); timer = null; children[name]?.kill(); },
      // Stops the child and resolves once it has exited (at most waitMs).
      stopAndWait(waitMs = 10_000) {
        const child = children[name];
        this.stop();
        if (!child || child.exitCode !== null || child.signalCode !== null) return Promise.resolve(null);
        return new Promise(resolve => {
          const t = setTimeout(() => resolve(child.pid), waitMs);
          child.once('exit', () => { clearTimeout(t); resolve(child.pid); });
        });
      },
    };
  };
  const srv = keep('server', server, logs.server);
  const tun = cloudflared ? keep('cloudflared', cloudflared, logs.cloudflared) : null;
  srv.start();
  let lastHealthy = 0, checking = false;
  const health = tun && setInterval(async () => {
    if (checking || stopped) return;
    checking = true;
    try {
      const ok = await serverHealthy(port, children.server?.pid);
      if (stopped) return;
      if (ok) {
        lastHealthy = Date.now();
        if (!tun.running) { log('server healthy, starting cloudflared'); tun.start(); }
      } else if (tun.running && Date.now() - lastHealthy > unhealthyMs) {
        log(`server not healthy for ${Math.round(unhealthyMs / 1000)} s, stopping cloudflared`);
        tun.stop();
      }
    } finally { checking = false; }
  }, healthMs);
  log(`supervisor ${process.pid} running server${cloudflared ? ', cloudflared once the server is healthy' : ''}`);

  let offAt = readUntil(dataDir);
  if (offAt === null) {
    offAt = startedAt + defaultHours * 3_600_000;
    try { writeUntil(dataDir, offAt, defaultHours); } catch (e) { log(`until.json not written: ${e.code || e.message}`); }
    log(`no readable until.json, turning off ${defaultHours} h from this start, at ${new Date(offAt).toISOString()}`);
  } else log(`turns itself off at ${endText(offAt)}`);
  let ending = false;
  const selfOff = async () => {
    if (ending) return;
    ending = true;
    stopped = true;
    clearInterval(health); clearInterval(clock);
    // Like `off`: cloudflared first, so the tunnel never publishes a port with nothing behind it, then the server.
    const tunnelPid = tun ? await tun.stopAndWait() : null;
    if (tunnelPid) log(`cloudflared stopped (pid ${tunnelPid})`);
    const serverPid = await srv.stopAndWait();
    if (serverPid) log(`server stopped (pid ${serverPid})`);
    for (const f of ['pids.json', 'cloudflared.pid', 'homerpc.pid', 'until.json']) rmSync(join(dataDir, f), { force: true });
    log(`turned itself off after ${((Date.now() - startedAt) / 3_600_000).toFixed(1)} h`);
    exit(0);
  };
  const clock = setInterval(() => {
    if (stopped) return;
    const t = readUntil(dataDir);
    if (t !== null && t !== offAt) { offAt = t; log(`end moved to ${endText(offAt)}`); }
    if (Date.now() >= offAt) selfOff();
  }, untilCheckMs);
  return {
    children,
    get offAt() { return offAt; },
    selfOff,
    stop() {
      stopped = true;
      clearInterval(health); clearInterval(clock);
      srv.stop(); tun?.stop();
    },
  };
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const dataDir = dataDirOf();
  const port = Number(process.env.HOMERPC_PORT || 8899);
  const yml = join(dataDir, 'cloudflared.yml');
  // The server's own lines and this supervisor's restart lines share homerpc.log, which `on` passed as stdout.
  supervise({
    dataDir, port,
    server: [process.execPath, '--no-warnings', join(ROOT, 'src', 'server.mjs')],
    cloudflared: existsSync(yml) ? [findCloudflared(), 'tunnel', '--no-autoupdate', '--metrics', `127.0.0.1:${port + 1}`, '--config', yml, 'run'] : null,
    logs: { server: join(dataDir, 'homerpc.log'), cloudflared: join(dataDir, 'cloudflared.log') },
    exit: code => process.exit(code),
  });
}
