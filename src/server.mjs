// HTTP + WebSocket on one local port, the same URL for both, like a Helius endpoint.
import http from 'node:http';
import { fileURLToPath } from 'node:url';
import { join, dirname } from 'node:path';
import { existsSync, readFileSync } from 'node:fs';
import { timingSafeEqual } from 'node:crypto';
import { WebSocketServer } from 'ws';
import { Pool, DEFAULT_UPSTREAMS, BusyError } from './pool.mjs';
import { TxCache } from './cache.mjs';
import { Gateway } from './gateway.mjs';
import { Hub } from './hub.mjs';
import { Tracker } from './tracker.mjs';
import { TradeJournal } from './journal.mjs';
import { ReadRoutes } from './read-routes.mjs';
import { Overflow, presets } from './overflow.mjs';
import { createFallback } from './fallback.mjs';
import { loadUpstreams, DEFAULT_WS, DEFAULT_TUNNEL_DECLINE } from './upstreams.mjs';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
export const PORT = Number(process.env.HOMERPC_PORT || 8899);
const MAX_BODY = 4 * 2 ** 20;
const MAX_BATCH = 100;
// Marks an answer homerpc could not give (busy, no upstream answered, a method it lacks, an internal error, a holder
// failure) with its reason, and the method; symbols, so they never reach the JSON. A tunnel caller gets HTTP 503 for
// a request holding any such answer, and its gateway takes the request to its fallback endpoint.
const HAND_BACK = Symbol('handBack'), HAND_METHOD = Symbol('method');
// Only fixed labels reach the log. A method is arbitrary client text, even on an authenticated request.
const LOG_METHODS = new Set(['getTransaction', 'getSignaturesForAddress', 'getSignatureStatuses', 'getTransactionsForAddress',
  'getAsset', 'getAssetBatch', 'getAssetsByOwner', 'searchAssets', 'getPriorityFeeEstimate', 'getRecentPrioritizationFees',
  'getTokenAccounts', 'getTokenLargestAccounts', 'getTokenSupply', 'getBalance', 'getAccountInfo', 'getMultipleAccounts',
  'getProgramAccounts', 'getLatestBlockhash', 'getSlot', 'simulateTransaction', 'sendTransaction']);
function countMethod(counts, method) {
  const label = LOG_METHODS.has(method) ? method : 'other';
  counts[label] = (counts[label] || 0) + 1;
}

// Any web page can POST to localhost from a browser, so only local pages and extensions get in, and the Host check
// stops DNS rebinding. Scripts send no Origin.
const LOCAL_HOST = /^(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$/i;
export function allowed(headers) {
  if (!LOCAL_HOST.test(headers.host || '')) return false;
  const o = headers.origin;
  return !o || /^(https?:\/\/(127\.0\.0\.1|localhost)(:\d+)?|chrome-extension:\/\/[a-p]{32})$/i.test(o);
}

// Who is calling: 'local', 'tunnel' or null. Anything that came through Cloudflare carries cf-ray, whatever its Host
// says, and needs the token in its path. Tunnel callers are Workers, so a browser Origin there is refused too.
export function gate(headers, url = '/', tunnel = null) {
  const host = (headers.host || '').toLowerCase();
  const remote = !!(headers['cf-ray'] || headers['cf-connecting-ip'] || (tunnel?.host && host === tunnel.host));
  if (!remote) return allowed(headers) ? 'local' : null;
  if (!tunnel?.token || headers.origin) return null;
  const got = Buffer.from(/^\/t\/([\w-]+)\/?$/.exec(url.split('?')[0])?.[1] || '');
  const want = Buffer.from(tunnel.token);
  return got.length === want.length && timingSafeEqual(got, want) ? 'tunnel' : null;
}

// On a wildcard listener only requests actually arriving on 127.0.0.1 get the local gate.
// Neither Host nor forwarded headers can grant local privileges.
export function callerFor(req, tunnel, config) {
  if (config.bind !== '0.0.0.0' || req.socket.localAddress === '127.0.0.1')
    return gate(req.headers, req.url, tunnel);
  if (!config.token || req.headers.origin) return null;
  const got = Buffer.from(req.headers.authorization || '');
  const want = Buffer.from('Bearer ' + config.token);
  return got.length === want.length && timingSafeEqual(got, want) ? 'remote' : null;
}

export function loadTunnel(dataDir) {
  const f = join(dataDir, 'tunnel.json');
  return existsSync(f) ? JSON.parse(readFileSync(f, 'utf8')) : null;
}

export async function start({ port = PORT, upstreams = DEFAULT_UPSTREAMS, wsUrl = DEFAULT_WS, dataDir = join(ROOT, 'data'), hubOptions = {}, poolOptions = {}, routeOptions = {}, holderOptions = {}, trackerOptions = {}, journalOptions = {}, tunnelWaitMs = 2_000, clientPingMs = 30_000, maxClientBuffer = 8 * 2 ** 20, log = () => {}, rateLogMs = 60_000 } = {}) {
  const config = loadUpstreams(dataDir, { http: upstreams, ws: [].concat(wsUrl) });   // throws on a bad file
  const overflow = new Overflow(presets(config.overflow, config.http, port));
  const cache = new TxCache(join(dataDir, 'tx-cache.sqlite'));
  const tunnel = loadTunnel(dataDir);
  const pool = new Pool(config.http, { usageFile: join(dataDir, 'usage.json'), ...poolOptions });
  const routes = config.readRoutes && new ReadRoutes(config.readRoutes, join(dataDir, 'read-credits.sqlite'), routeOptions);
  const gateway = new Gateway({ pool, routes, cache, holderOptions, denseHistory: config.denseHistory, combineAccounts: config.combineAccounts });
  const hub = new Hub({ url: config.ws, gateway, log, ...hubOptions });
  const journal = new TradeJournal({ file: join(dataDir, 'trade-journal.sqlite'), gateway, log, ...journalOptions });
  const tracker = new Tracker({ hub, gateway, journal, file: join(dataDir, 'tracked.json'), log, ...trackerOptions });
  // Tracking is this PC's own business: a tunnel caller can neither start, end nor list it.
  const local = {
    homerpcTrack: ([address, o = {}] = []) => tracker.track(address, { hours: o?.hours ?? 6, trades: o?.trades ?? false }),
    homerpcUntrack: ([address] = []) => tracker.untrack(address),
    homerpcTracked: () => tracker.status(),
    homerpcTrades: ([mint, options]) => journal.follow(mint, options),
    homerpcJournal: ([mint, options]) => journal.page(mint, options),
  };
  const started = Date.now();
  const clients = { pingTimeouts: 0, slowTerminated: 0, batchesRefused: 0 };
  const fallback = createFallback(config.fallback, countMethod);
  const direct = new Set(config.fallback?.decline ?? DEFAULT_TUNNEL_DECLINE);
  const decline = new Set(config.tunnelDecline), declined = {};
  // A tunnel caller waits this long for a slot, then goes to its fallback instead of queueing here.
  const tunnelWait = { maxWaitMs: config.tunnelWaitMs ?? tunnelWaitMs };
  // Calls homerpc could not answer and handed to a tunnel caller's fallback, per reason and per method.
  const handedBack = { busy: 0, noAnswer: 0, notHere: 0, internal: 0, holders: 0, methods: {} };
  const tunnelHttp = { calls: 0, fallback: 0, declined: 0, siblings: 0 };
  const newMinute = () => ({ handed: {}, declined: {}, reasons: {}, siblings: 0 });
  let minute = newMinute();
  const handBack = out => {
    tunnelHttp.fallback += out.length;
    for (const o of out) {
      if (!o[HAND_BACK]) { tunnelHttp.siblings++; minute.siblings++; continue; }
      countMethod(minute.handed, o[HAND_METHOD]);
      const reason = o[HAND_BACK];
      minute.reasons[reason] = (minute.reasons[reason] || 0) + 1;
      handedBack[o[HAND_BACK]] = (handedBack[o[HAND_BACK]] || 0) + 1;
      handedBack.methods[o[HAND_METHOD]] = (handedBack.methods[o[HAND_METHOD]] || 0) + 1;
    }
  };
  const declineError = (id, method) => {
    declined[method] = (declined[method] || 0) + 1;
    return { jsonrpc: '2.0', id, error: { code: -32601, message: `homerpc: ${method} is left to the fallback endpoint` } };
  };
  // One line a minute, only for a minute in which calls were rate limited or handed back.
  let limitedBefore = 0, busyBefore = 0, fallbackBefore = 0;
  const rateLog = setInterval(() => {
    const limited = pool.upstreams.reduce((n, u) => n + u.stats.limited, 0), busy = pool.busy;
    if (limited > limitedBefore || busy > busyBefore || tunnelHttp.fallback > fallbackBefore) {
      const handed = Object.values(minute.handed).reduce((n, x) => n + x, 0);
      const by = pool.upstreams.filter(u => u.stats.limited).map(u => `${u.name} ${u.stats.limited}`).join(', ');
      log(`rate limited in the last minute: ${limited - limitedBefore} upstream 429s, ${busy - busyBefore} calls refused busy, ${handed} handed back to the tunnel's fallback (totals: ${by || 'none'}) HTTP ${JSON.stringify(minute)}`);
    }
    limitedBefore = limited; busyBefore = busy;
    fallbackBefore = tunnelHttp.fallback;
    minute = newMinute();
  }, rateLogMs);
  rateLog.unref?.();

  // wait: { maxWaitMs } for a pool slot, the tunnel caller's over HTTP; empty keeps the pool's own.
  async function answer(req, caller = 'local', wait = {}) {
    const { id = null, method, params } = req || {};
    if (typeof method !== 'string') return { jsonrpc: '2.0', id, error: { code: -32600, message: 'invalid request' } };
    if (Object.hasOwn(local, method)) {
      if (caller !== 'local') return { jsonrpc: '2.0', id, error: { code: -32601, message: `homerpc: ${method} is for local callers only` } };
      try { return { jsonrpc: '2.0', id, result: await local[method](Array.isArray(params) ? params : []) }; } catch (e) {
        return { jsonrpc: '2.0', id, error: e?.code ? { code: e.code, message: e.message } : { code: -32603, message: `homerpc: ${e?.message || e}` } };
      }
    }
    const mark = (out, why) => Object.assign(out, { [HAND_BACK]: why, [HAND_METHOD]: method });
    try {
      if ((gateway.accounts || gateway.dense) && caller !== 'local') wait = { ...wait, bypassCombine: true, remote: true };
      const { handBack, ...res } = await gateway.rpc(method, params, wait);
      const out = { jsonrpc: '2.0', id, ...res };
      return handBack ? mark(out, handBack) : out;
    } catch (e) {
      if (e instanceof BusyError) return mark({ jsonrpc: '2.0', id, error: { code: e.code, message: e.message } }, 'busy');
      return mark({ jsonrpc: '2.0', id, error: { code: -32603, message: `homerpc: ${e.message}` } }, 'internal');
    }
  }

  // Route individual requests only. A successful batch sibling, a management call or a
  // definitive upstream RPC error must never be replayed at the fallback.
  let batchSerial = 0;
  async function route(req, caller, batchId) {
    const method = req?.method;
    if (caller === 'tunnel' || typeof method !== 'string' || method.startsWith('homerpc') ||
        method === 'requestAirdrop' || /[sS]ubscribe$/.test(method))
      return answer(req, caller, caller === 'tunnel' ? tunnelWait : {});
    if (config.fallback && direct.has(method)) return fallback.forward(req, 'declined');
    const useLane = caller === 'local' && overflow.supports(method);
    const wait = config.fallback || useLane ? { maxWaitMs: config.fallback?.waitMs ?? 2000 } : {};
    if (gateway.accounts && method === 'getAccountInfo') Object.assign(wait, { batchId, bypassCombine: !!config.fallback || useLane });
    if (caller === 'local' && routes?.supports(method)) wait.personal = true;
    const out = await answer(req, caller, wait);
    const reason = out[HAND_BACK];
    if (useLane && (reason === 'busy' || reason === 'noAnswer')) {
      const spare = await overflow.tryRead(req);
      if (spare) return spare;
    }
    return reason && config.fallback ? fallback.forward(req, reason) : out;
  }

  const server = http.createServer((req, res) => {
    const send = (code, body, type = 'application/json') => {
      const headers = { 'content-type': type };
      if (req.headers.origin) { headers['access-control-allow-origin'] = req.headers.origin; headers.vary = 'origin'; }
      res.writeHead(code, headers);
      res.end(typeof body === 'string' ? body : JSON.stringify(body));
    };
    const caller = callerFor(req, tunnel, config);
    if (!caller) return send(403, { error: 'forbidden' });
    if (caller === 'local' && req.method === 'OPTIONS') {
      res.writeHead(204, { 'access-control-allow-origin': req.headers.origin || '*', 'access-control-allow-headers': 'content-type', 'access-control-allow-methods': 'POST, GET' });
      return res.end();
    }
    if (caller === 'local' && req.method === 'GET' && req.url === '/health') return send(200, 'ok', 'text/plain');
    if (caller === 'local' && req.method === 'GET' && req.url === '/status') return send(200, { ok: true, pid: process.pid, uptimeSecs: Math.round((Date.now() - started) / 1000), ...gateway.status(), hub: hub.status(), tracked: tracker.status(), journal: journal.status(), clients: { connected: wss.clients.size, ...clients }, overflow: overflow.status(), fallback: fallback.stats, tunnelDeclined: declined, handedBack, tunnelHttp });
    if (req.method !== 'POST') return send(405, { error: 'POST JSON-RPC here' });
    const parts = [];
    let size = 0;
    req.on('data', c => { size += c.length; if (size > MAX_BODY) req.destroy(); else parts.push(c); });
    req.on('end', async () => {
      let body;
      try { body = JSON.parse(Buffer.concat(parts).toString()); } catch { return send(400, { jsonrpc: '2.0', id: null, error: { code: -32700, message: 'parse error' } }); }
      if (Array.isArray(body) && body.length > MAX_BATCH) { clients.batchesRefused++; return send(400, { jsonrpc: '2.0', id: null, error: { code: -32600, message: `homerpc: a batch may hold at most ${MAX_BATCH} calls` } }); }
      // A tunnel caller falls back to its other endpoint on a 5xx: a batch with any declined call goes there whole.
      if (caller === 'tunnel') {
        const calls = Array.isArray(body) ? body : [body];
        tunnelHttp.calls += calls.length;
        const first = calls.find(c => decline.has(c?.method));
        if (first) {
          tunnelHttp.fallback += calls.length;
          for (const c of calls) {
            if (decline.has(c?.method)) { tunnelHttp.declined++; countMethod(minute.declined, c.method); }
            else { tunnelHttp.siblings++; minute.siblings++; }
          }
          const errs = calls.map(c => (decline.has(c?.method) ? declineError(c.id ?? null, c.method) : { jsonrpc: '2.0', id: c?.id ?? null, error: { code: -32601, message: `homerpc: batch left to the fallback endpoint because it holds ${first.method}` } }));
          return send(503, Array.isArray(body) ? errs : errs[0]);
        }
      }
      let out;
      if (Array.isArray(body)) {
        const id = ++batchSerial;
        const pending = body.map(b => route(b, caller, id));
        gateway.accounts?.flushBatch(id);
        out = await Promise.all(pending);
      } else out = await route(body, caller);
      // Something homerpc could not answer: the tunnel caller's fallback endpoint takes the whole request.
      if (caller === 'tunnel' && [].concat(out).some(o => o[HAND_BACK])) { handBack([].concat(out)); return send(503, out); }
      // HTTP 429 when the limit is what stopped it, so client retry logic backs off.
      const busy = !Array.isArray(out) && out.error?.code === -32429;
      send(busy ? 429 : 200, out);
    });
  });

  const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_BODY });
  server.on('upgrade', (req, socket, head) => {
    const caller = callerFor(req, tunnel, config);
    if (!caller) { socket.write('HTTP/1.1 403 Forbidden\r\n\r\n'); return socket.destroy(); }
    wss.handleUpgrade(req, socket, head, ws => { ws.caller = caller; wss.emit('connection', ws); });
  });
  // A client that stops reading would grow our send buffer without end, and one that vanished without a close frame
  // would hold its subscriptions forever.
  const slow = ws => { if (ws.bufferedAmount > maxClientBuffer) { clients.slowTerminated++; ws.terminate(); return true; } return false; };
  const pinger = setInterval(() => {
    for (const ws of wss.clients) {
      if (slow(ws)) continue;
      if (!ws.alive) { clients.pingTimeouts++; ws.terminate(); continue; }
      ws.alive = false;
      ws.ping();
    }
  }, clientPingMs);
  pinger.unref?.();
  wss.on('connection', ws => {
    ws.alive = true;
    ws.on('pong', () => { ws.alive = true; });
    const client = { send: m => { if (ws.readyState === 1) { ws.send(JSON.stringify(m)); slow(ws); } } };
    const reply = (id, body) => client.send({ jsonrpc: '2.0', id, ...body });
    ws.on('message', async raw => {
      let m;
      try { m = JSON.parse(String(raw)); } catch { return reply(null, { error: { code: -32700, message: 'parse error' } }); }
      if (!m || typeof m.method !== 'string') return reply(m?.id ?? null, { error: { code: -32600, message: 'invalid request' } });
      const { id = null, method, params = [] } = m;
      // No fallback on a socket: a declined call gets the same error as over HTTP.
      if (ws.caller === 'tunnel' && decline.has(method)) return client.send(declineError(id, method));
      try {
        if (method === 'transactionSubscribe') return reply(id, { result: await hub.transactionSubscribe(client, params) });
        if (method === 'transactionUnsubscribe') return reply(id, { result: hub.transactionUnsubscribe(client, params[0]) });
        if (/Unsubscribe$/.test(method)) return reply(id, { result: hub.unsubscribe(client, params[0]) });
        if (/Subscribe$/.test(method)) return reply(id, { result: await hub.subscribe(client, method, params) });
        client.send(await (ws.caller === 'tunnel' ? answer(m, ws.caller) : route(m, ws.caller)));
      } catch (e) {
        reply(id, { error: e?.code ? e : { code: -32603, message: `homerpc: ${e?.message || e}` } });
      }
    });
    ws.on('close', () => hub.dropAll(client));
    ws.on('error', () => {});
  });

  await new Promise((resolve, reject) => { server.once('error', reject); server.listen(port, config.bind ?? '127.0.0.1', resolve); });
  void overflow.qualify(pool);
  void routes?.qualify(pool);
  tracker.resume();
  return {
    port: server.address().port, hub, gateway, pool, cache, clients, wss, tracker, journal,
    stop: async () => { clearInterval(pinger); clearInterval(rateLog); overflow.stop(); routes?.stop(); tracker.stop(); journal.stop(); hub.stop(); gateway.stop(); pool.stop(); for (const c of wss.clients) c.terminate(); await new Promise(r => server.close(r)); cache.close(); },
  };
}

// A rejected promise nobody awaited is logged and survives. An uncaught exception leaves state unknown, so the process
// exits and the supervisor starts a clean one.
export function installCrashHandlers(proc = process, write = t => process.stderr.write(t)) {
  const stamp = (kind, e) => write(`${new Date().toISOString()} ${kind}: ${e?.stack || e}\n`);
  proc.on('unhandledRejection', e => stamp('unhandledRejection', e));
  proc.on('uncaughtException', e => { stamp('uncaughtException', e); proc.exit(1); });
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  installCrashHandlers();
  const log = t => console.log(`${new Date().toISOString()} ${t}`);
  let s;
  try { s = await start({ dataDir: process.env.HOMERPC_DATA || undefined, log }); } catch (e) { log(`did not start: ${e.message}`); process.exit(1); }
  console.log(`${new Date().toISOString()} homerpc on http://127.0.0.1:${s.port} pid ${process.pid}`);
  const bye = async () => { await s.stop(); process.exit(0); };
  process.on('SIGINT', bye);
  process.on('SIGTERM', bye);
}
