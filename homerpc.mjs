#!/usr/bin/env node
// The switch: node homerpc.mjs demo [signature] | init | on [hours] | off | always [off] | status | check | track <address> [hours] [--trades] | untrack <address> | tunnel-init <hostname> | copy-url | secret-url | rotate-token
import './src/quiet.mjs';   // first, so it also covers warnings raised while the other modules load
import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { homedir } from 'node:os';
import { mkdirSync, writeFileSync, readFileSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { findCloudflared, parseHours, offTimer, readUntil, writeUntil, DEFAULT_HOURS } from './src/supervise.mjs';
import { ROOT, dataDirOf, hint, install } from './src/paths.mjs';
import { addStartup, removeStartup, hasStartup } from './src/startup.mjs';
import { turnOn, turnOff, getStatus, readyConnections, tunnelStatus } from './src/control.mjs';
import { loadUpstreams } from './src/upstreams.mjs';
import { runCheck } from './src/check.mjs';
import { secretUrl, rotateToken } from './src/tunnel.mjs';

const DATA = dataDirOf();
const PORT = Number(process.env.HOMERPC_PORT || 8899);
const TUNNEL = join(DATA, 'tunnel.json'), TUNNEL_YML = join(DATA, 'cloudflared.yml');
const CLOUDFLARED = findCloudflared();

// Every run has an end: `on [hours]`, 12 by default. `on` again moves the end and restarts nothing. Only `always`, and
// the login start it sets up with `on --always`, has none.
async function on(arg) {
  const hours = arg === '--always' ? Infinity : parseHours(arg);   // a bad value is a one-line error before anything starts
  const r = await turnOn({ root: ROOT, dataDir: DATA, port: PORT, hours });
  if (!r.ok) { console.error(`not ready: ${r.message}. See ${join(DATA, 'homerpc.log')} and ${join(DATA, 'cloudflared.log')}`); process.exitCode = 1; return; }
  console.log(`on: http://127.0.0.1:${PORT} (same URL for ws://, server pid ${r.server.pid})`);
  if (r.tunnel) console.log(`tunnel ready: https://${JSON.parse(readFileSync(TUNNEL, 'utf8')).host}, ${r.tunnel} connection(s)`);
  console.log(hint(hours === Infinity ? 'stays on until node homerpc.mjs off' : `turns itself off at ${new Date(r.offAt).toLocaleString()} (in ${r.hours} h); node homerpc.mjs on [hours] again to extend`));
  return true;
}

// No end, and a start at every login. `always off` takes the login start away and gives a running homerpc a normal end.
async function always(arg) {
  if (arg === 'off') {
    const had = removeStartup();
    const running = readUntil(DATA) === Infinity && await getStatus(PORT);
    if (running) writeUntil(DATA, Date.now() + DEFAULT_HOURS * 3_600_000, DEFAULT_HOURS);
    console.log(`${had ? 'no longer starts at login' : 'was not set to start at login'}${running ? hint(`; still on, turns itself off in ${DEFAULT_HOURS} h, or now with node homerpc.mjs off`) : ''}`);
    return;
  }
  if (arg !== undefined) throw new Error('usage: node homerpc.mjs always [off]');
  // npx keeps its copy in a cache that npm may clear, and the login start would then point at nothing.
  if (install() === 'npx') throw new Error('always needs a copy that stays: clone github.com/MTG9T4/HomeRPC and run it from there');
  if (!await on('--always')) return;
  const vars = Object.fromEntries(['HOMERPC_PORT', 'HOMERPC_DATA'].filter(k => process.env[k]).map(k => [k, k === 'HOMERPC_DATA' ? DATA : process.env[k]]));
  console.log(`starts at login: ${addStartup({ script: join(ROOT, 'homerpc.mjs'), vars })}`);
}

// Needs `cloudflared tunnel login` done once. The token never reaches the console or the log.
function tunnelInit(host) {
  if (!/^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/.test(host || '')) throw new Error('usage: node homerpc.mjs tunnel-init rpc.example.com');
  mkdirSync(DATA, { recursive: true });
  const cf = (...a) => execFileSync(CLOUDFLARED, a, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
  const list = JSON.parse(cf('tunnel', 'list', '--name', 'homerpc', '--output', 'json') || 'null') || [];
  const id = list[0]?.id || /([0-9a-f-]{36})/.exec(cf('tunnel', 'create', 'homerpc'))[1];
  cf('tunnel', 'route', 'dns', id, host);
  const creds = join(homedir(), '.cloudflared', `${id}.json`).replaceAll('\\', '/');
  writeFileSync(TUNNEL_YML, `tunnel: ${id}\ncredentials-file: ${creds}\ningress:\n  - hostname: ${host}\n    service: http://127.0.0.1:${PORT}\n  - service: http_status:404\n`);
  const token = existsSync(TUNNEL) ? JSON.parse(readFileSync(TUNNEL, 'utf8')).token : randomBytes(32).toString('base64url');
  writeFileSync(TUNNEL, JSON.stringify({ host, token }), { mode: 0o600 });
  console.log(`tunnel ${id} routes https://${host}. Restart homerpc to use it.`);
}

// Puts the full secret URL on the clipboard, for pasting into the remote client configuration.
function copyUrl() {
  const { host, token } = JSON.parse(readFileSync(TUNNEL, 'utf8'));
  const [program, ...args] = process.platform === 'win32' ? ['clip'] : process.platform === 'darwin' ? ['pbcopy']
    : process.env.WAYLAND_DISPLAY ? ['wl-copy'] : ['xclip', '-selection', 'clipboard'];
  execFileSync(program, args, { input: `wss://${host}/t/${token}`, stdio: ['pipe', 'ignore', 'ignore'] });
  console.log('secret URL is on the clipboard');
}

async function off() {
  const killed = await turnOff({ dataDir: DATA, port: PORT });
  if (killed.stillRunning) { process.exitCode = 1; return; }
  console.log(killed.length ? `off (stopped ${killed.join(', ')})` : 'already off');
  if (hasStartup()) console.log(hint('starts again at your next login; node homerpc.mjs always off stops that'));
}

// A JSON-RPC call to the running server. Off, or not answering, is one line and exit 1 like any CLI error.
async function local(method, params) {
  let r;
  try {
    r = await fetch(`http://127.0.0.1:${PORT}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }), signal: AbortSignal.timeout(30_000) });
  } catch { throw new Error(`homerpc is off on port ${PORT}`); }
  let body = null;
  try { body = await r.json(); } catch { /* not homerpc */ }
  if (!body || !('result' in body || 'error' in body)) throw new Error(`port ${PORT} did not answer like homerpc (HTTP ${r.status})`);
  if (body.error) throw new Error(String(body.error.message).replace(/^homerpc: /, ''));
  return body.result;
}

async function track(address, ...args) {
  const trades = args.includes('--trades');
  const [hours, extra] = args.filter(a => a !== '--trades');
  if (!address || extra !== undefined || args.length > (trades ? 2 : 1)) throw new Error('usage: node homerpc.mjs track <address> [hours] [--trades]');
  const r = await local('homerpcTrack', [address, { ...(hours === undefined ? {} : { hours: Number(hours) }), ...(trades ? { trades } : {}) }]);
  console.log(`tracking ${r.address}${r.trades ? ' (trades only)' : ''} until ${r.until} (${r.hoursLeft} h left)`);
}

async function untrack(address) {
  if (!address) throw new Error('usage: node homerpc.mjs untrack <address>');
  if (!(await local('homerpcUntrack', [address]))) throw new Error(`${address} is not tracked`);
  console.log(`untracked ${address}`);
}

async function show() {
  const s = await getStatus(PORT);
  const tunnel = tunnelStatus({ dataDir: DATA, port: PORT });
  if (tunnel.configured) tunnel.readyConnections = await readyConnections(tunnel.metricsPort);
  const timer = { ...offTimer(DATA), startsAtLogin: hasStartup() };   // offAt and hoursLeft or always, and a note under 15 minutes
  if (!s) return console.log(JSON.stringify({ on: false, ...timer, tunnel }, null, 2));
  console.log(JSON.stringify({ ...s, ...timer, tunnel }, null, 2));
}

const cmd = process.argv[2];
try {
  if (cmd === 'init') {
    mkdirSync(DATA, { recursive: true, mode: 0o700 });
    try {
      writeFileSync(join(DATA, 'upstreams.json'), readFileSync(join(ROOT, 'upstreams.example.json')), { flag: 'wx', mode: 0o600 });
      console.log('Created upstreams.json in the data directory. Defaults work without credentials.');
    } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      console.log('Kept existing upstreams.json unchanged.');
    }
  }
  else if (cmd === 'demo') {
    const { runDemo } = await import('./src/demo.mjs');
    const tty = process.stdout.isTTY;
    process.exitCode = await runDemo({ signature: process.argv[3], color: tty && !process.env.NO_COLOR, pauseMs: tty ? 900 : 0 }) ? 0 : 1;
  }
  else if (cmd === 'on') await on(process.argv[3]);
  else if (cmd === 'off') await off();
  else if (cmd === 'always') await always(process.argv[3]);
  else if (cmd === 'status') await show();
  else if (cmd === 'tunnel-init') tunnelInit(process.argv[3]);
  else if (cmd === 'copy-url') copyUrl();
  else if (cmd === 'check') { process.exitCode = await runCheck({ ...loadUpstreams(DATA), port: PORT, dataDir: DATA }); }
  else if (cmd === 'secret-url') process.exitCode = secretUrl({ dataDir: DATA });
  else if (cmd === 'rotate-token') console.log(rotateToken({ dataDir: DATA }));
  else if (cmd === 'track') await track(...process.argv.slice(3));
  else if (cmd === 'untrack') await untrack(process.argv[3]);
  else { console.log(hint('usage: node homerpc.mjs demo [signature] | init | on [hours] | off | always [off] | status | check | track <address> [hours] [--trades] | untrack <address> | tunnel-init <hostname> | copy-url | secret-url | rotate-token')); process.exitCode = 1; }
} catch (e) {
  // One line, no stack: these are for people at a terminal.
  console.error(`homerpc ${cmd}: ${hint(String(e?.message || e).split('\n')[0])}`);
  process.exitCode = 1;
}
