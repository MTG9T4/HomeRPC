// `node homerpc.mjs check`: a preflight that prints PASS, WARN or FAIL per line. Upstreams are named by name and
// WebSocket URLs by host, because either can carry a key; the tunnel token is read in this process and never shown.
import { Pool } from './pool.mjs';
import { Overflow, presets } from './overflow.mjs';
import { createFallback } from './fallback.mjs';
import https from 'node:https';
import { lookup as dnsLookup, Resolver } from 'node:dns/promises';
import { isIP } from 'node:net';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { hostOf } from './upstreams.mjs';
import { getStatus, readyConnections, foreignListener } from './control.mjs';
import { readTunnel } from './tunnel.mjs';

const ms = t0 => `${Date.now() - t0} ms`;

async function getSlot(url, timeoutMs) {
  const t0 = Date.now();
  try {
    const r = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getSlot', params: [{ commitment: 'confirmed' }] }), signal: AbortSignal.timeout(timeoutMs) });
    let body = null;
    try { body = await r.json(); } catch { /* not JSON */ }
    if (typeof body?.result === 'number') return { ok: true, detail: `slot ${body.result} in ${ms(t0)}` };
    return { ok: false, detail: body?.error ? `error ${body.error.code}` : `HTTP ${r.status}` };
  } catch (e) { return { ok: false, detail: e.name === 'TimeoutError' ? `no answer in ${timeoutMs} ms` : (e.cause?.code || e.name) }; }
}

// Jito's getTipAccounts at <origin>/api/v1/getTipAccounts: a read with no key that shows the block engine answers.
async function tipAccounts(url, timeoutMs) {
  const t0 = Date.now();
  try {
    const r = await fetch(`${new URL(url).origin}/api/v1/getTipAccounts`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getTipAccounts', params: [] }), signal: AbortSignal.timeout(timeoutMs) });
    let body = null;
    try { body = await r.json(); } catch { /* not JSON */ }
    if (Array.isArray(body?.result)) return { ok: true, detail: `reachable in ${ms(t0)}, ${body.result.length} tip accounts` };
    return { ok: false, detail: `not reachable: ${body?.error ? `error ${body.error.code}` : `HTTP ${r.status}`} after ${ms(t0)}` };
  } catch (e) { return { ok: false, detail: `not reachable: ${e.name === 'TimeoutError' ? `no answer in ${timeoutMs} ms` : (e.cause?.code || e.name)}` }; }
}

function firstSlot(url, timeoutMs) {
  return new Promise(resolve => {
    const t0 = Date.now();
    let ws;
    const done = r => { clearTimeout(timer); try { ws.close(); } catch { /* closing */ } resolve(r); };
    const timer = setTimeout(() => done({ ok: false, detail: `no slot message in ${timeoutMs} ms` }), timeoutMs);
    try { ws = new WebSocket(url); } catch (e) { return done({ ok: false, detail: e.name }); }
    ws.onopen = () => ws.send(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'slotSubscribe' }));
    ws.onmessage = e => { try { if (JSON.parse(String(e.data)).method === 'slotNotification') done({ ok: true, detail: `first slot message in ${ms(t0)}` }); } catch { /* bad frame */ } };
    ws.onerror = () => done({ ok: false, detail: 'connect failed' });
  });
}

// Requests to our own public hostname, resolved through 1.1.1.1: a home resolver can cache "no such name".
export function publicRequest(host) {
  const dns = new Resolver();
  dns.setServers(['1.1.1.1']);
  let ip;
  return async (path, { method = 'POST', body } = {}) => {
    ip = ip || (await dns.resolve4(host))[0];
    const lookup = (_h, o, cb) => (o?.all ? cb(null, [{ address: ip, family: 4 }]) : cb(null, ip, 4));
    return new Promise((resolve, reject) => {
      const req = https.request({ host, path, method, lookup, timeout: 20_000, headers: { 'content-type': 'application/json' } }, res => {
        let text = '';
        res.on('data', c => { text += c; });
        res.on('end', () => resolve({ status: res.statusCode, text }));
      });
      req.on('error', reject);
      req.on('timeout', () => req.destroy(new Error('timeout')));
      if (body) req.write(body);
      req.end();
    });
  };
}

export async function runCheck({ denseHistory, readRoutes, combineAccounts, http, ws, fallback, overflow, port, dataDir, metricsPort = port + 1, resolve = h => dnsLookup(h).then(r => r.address), tunnelRequest = null, timeoutMs = 10_000, print = console.log }) {
  let fails = 0, warns = 0, token = null;
  const line = (level, what, detail = '') => {
    if (level === 'FAIL') fails++;
    if (level === 'WARN') warns++;
    const text = `${level.padEnd(4)}  ${what}${detail ? `: ${detail}` : ''}`;
    print(token ? text.replaceAll(token, '<token>') : text);
  };

  line('PASS', 'dense history', denseHistory ? 'enabled for finalized full JSON pages' : 'off');
  line('PASS', 'account grouping', combineAccounts ? 'enabled for compatible local base64 reads' : 'off');
  for (const r of readRoutes ?? []) line('PASS', 'read route ' + r.name, 'configured for ' + r.period + ', no paid probe in check');
  // Regular upstreams: their lines wait until all are tried. One that cannot be resolved or reached is a WARN while
  // another one passes its getSlot, and
  // a FAIL only when none does.
  const regular = [];
  let answering = 0;
  for (const u of http) {
    // A relay takes only sends, so it is asked for its tip accounts instead: nothing is sent.
    if (u.relay) {
      const r = await tipAccounts(u.url, timeoutMs);
      regular.push([r.ok ? 'PASS' : 'WARN', `relay ${u.name}`, r.detail]);   // printed in order with the rest
      continue;
    }
    const host = new URL(u.url).hostname;
    if (isIP(host)) regular.push(['PASS', `dns ${u.name}`, 'an IP address']);
    else {
      try {
        const ip = await resolve(host);
        if (ip === '0.0.0.0') regular.push(['WARN', `dns ${u.name}`, 'answered 0.0.0.0, the local DNS blocks it']);
        else regular.push(['PASS', `dns ${u.name}`, ip]);
      } catch (e) { regular.push(['DOWN', `dns ${u.name}`, e.code || e.message]); continue; }
    }
    const r = await getSlot(u.url, timeoutMs);
    if (r.ok) answering++;
    regular.push([r.ok ? 'PASS' : 'DOWN', `getSlot ${u.name}`, r.detail]);
  }
  for (const [level, what, detail] of regular) {
    if (level !== 'DOWN') line(level, what, detail);
    else line(answering ? 'WARN' : 'FAIL', what, answering ? `${detail} (another upstream answers)` : detail);
  }
  for (const url of ws) {
    const r = await firstSlot(url, timeoutMs);
    line(r.ok ? 'PASS' : 'FAIL', `socket ${hostOf(url)}`, r.detail);
  }

  if (overflow?.length) {
    const lanes = new Overflow(presets(overflow, http, port)), pool = new Pool(http);
    try {
      await lanes.qualify(pool);
      for (const l of lanes.status()) line(l.state === 'ready' ? 'PASS' : 'WARN', 'overflow ' + l.name, l.state);
    } finally { lanes.stop(); pool.stop(); }
  }
  if (fallback) {
    const r = await createFallback(fallback, () => {}).forward({ method: 'getSlot' }, 'check');
    const ok = Number.isSafeInteger(r.result);
    line(ok ? 'PASS' : 'FAIL', 'fallback', ok ? 'getSlot answered' : 'getSlot unavailable');
  }
  const s = await getStatus(port);
  if (!s && await foreignListener(port)) line('FAIL', 'server', `port ${port} is in use by another program`);
  else if (!s) line('WARN', 'server', `off on port ${port}`);
  else {
    for (const r of s.readRoutes ?? []) line(r.state === 'ready' && r.remaining ? 'PASS' : 'WARN', 'read route ' + r.name,
      r.state + ', ' + r.remaining + ' credits left');
    for (const t of s.journal?.tracked ?? []) if (t.tradesOnly)
      line(t.lastError || t.holesOpen ? 'WARN' : 'PASS', 'trades ' + t.mint, t.trades + ' trades, ' + t.holesOpen + ' holes, checked through ' + (t.checkedThrough ?? 'pending'));
    const h = s.hub || {};
    line('PASS', 'server', `pid ${s.pid}, up ${s.uptimeSecs} s, ${h.subscriptions ?? 0} subscriptions, ${s.clients?.connected ?? 0} clients, cache ${s.cache?.rows ?? 0} rows`);
    for (const u of s.upstreams || []) line(u.capped ? 'WARN' : 'PASS', `upstream ${u.name}`, `ok ${u.ok}, limited ${u.limited}, failed ${u.failed}${u.capped ? ', capped for today' : ''}${u.cooling?.length ? `, cooling ${u.cooling.join(' ')}` : ''}`);
  }

  if (existsSync(join(dataDir, 'cloudflared.yml')) && existsSync(join(dataDir, 'tunnel.json'))) {
    const t = readTunnel(dataDir);
    token = t.token;
    if (!s) line('WARN', 'tunnel', 'not checked while the server is off');
    else {
      const ready = await readyConnections(metricsPort);
      line(ready > 0 ? 'PASS' : 'FAIL', 'tunnel ready connections', ready === null ? 'metrics not answering' : String(ready));
      const req = tunnelRequest || publicRequest(t.host);
      const body = JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getSlot' });
      try {
        const no = await req('/', { body });
        line(no.status === 403 ? 'PASS' : 'FAIL', 'tunnel refuses a call without the token', `HTTP ${no.status}`);
        const t0 = Date.now(), yes = await req(`/t/${t.token}`, { body });
        let slot = null;
        try { slot = JSON.parse(yes.text).result; } catch { /* reported below */ }
        line(yes.status === 200 && typeof slot === 'number' ? 'PASS' : 'FAIL', 'tunnel getSlot with the token', `HTTP ${yes.status}${typeof slot === 'number' ? `, slot ${slot} in ${ms(t0)}` : ''}`);
      } catch (e) { line('FAIL', `tunnel ${t.host}`, e.code || e.message); }
    }
  } else line('PASS', 'tunnel', 'not set up');

  print(fails ? `${fails} FAILED, ${warns} warnings` : `all passed, ${warns} warnings`);
  return fails ? 1 : 0;
}
