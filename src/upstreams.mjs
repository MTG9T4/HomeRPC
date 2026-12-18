// Optional data/upstreams.json adds upstreams without editing code. It can hold keys in URLs, so nothing here ever
// echoes a URL: errors name the field, status names the upstream.
import { readRoutes } from './read-routes.mjs';
import { presets } from './overflow.mjs';
import { validateFallback } from './fallback.mjs';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { DEFAULT_UPSTREAMS, DEFAULT_RELAYS } from './pool.mjs';

export const DEFAULT_WS = ['wss://api.mainnet-beta.solana.com'];
// Calls homerpc serves badly or not at all. A tunnel caller (a remote gateway) gets HTTP 503 for these, which sends
// it to its paid fallback endpoint; local callers still get homerpc's own answer. Holder calls are served here since
// 2026-11-10; one that fails inside homerpc is handed back with a 503 by itself.
export const DEFAULT_TUNNEL_DECLINE = ['getTransactionsForAddress', 'getAsset', 'getAssetBatch', 'getAssetsByOwner', 'searchAssets', 'getPriorityFeeEstimate'];
const HTTP_FIELDS = new Set(['name', 'url', 'rps', 'methodRps', 'burst', 'history', 'only', 'except', 'dailyCap', 'relay', 'windowSecs', 'methodMax', 'totalMax', 'maxInflight']);
const TOP_FIELDS = new Set(['denseHistory', 'readRoutes', 'combineAccounts', 'replaceDefaults', 'http', 'ws', 'tunnelDecline', 'jito', 'tunnelWaitMs', '_comments', 'bind', 'token', 'fallback', 'overflow']);
const DEFAULT_RELAY_NAMES = new Set(DEFAULT_RELAYS.map(u => u.name));

const fail = msg => { throw new Error(`upstreams.json: ${msg}`); };
const isUrl = (v, protocols) => { try { return protocols.includes(new URL(v).protocol); } catch { return false; } };
const positive = v => typeof v === 'number' && Number.isFinite(v) && v > 0;
const methods = (v, at, { empty = false } = {}) => {
  if (!Array.isArray(v) || (!empty && !v.length) || !v.every(m => typeof m === 'string' && /^\w+$/.test(m))) fail(`${at} must be a ${empty ? '' : 'non-empty '}list of method names`);
};

export function validateConfig(cfg) {
  if (!cfg || typeof cfg !== 'object' || Array.isArray(cfg)) fail('must be a JSON object');
  for (const k of Object.keys(cfg)) if (!TOP_FIELDS.has(k)) fail(/^[a-zA-Z]{1,24}$/.test(k) ? `unknown field "${k}"` : 'unknown field');
  if (cfg.replaceDefaults !== undefined && typeof cfg.replaceDefaults !== 'boolean') fail('replaceDefaults must be true or false');
  if (cfg.bind !== undefined && !['127.0.0.1', '0.0.0.0'].includes(cfg.bind)) fail('bind must be 127.0.0.1 or 0.0.0.0');
  if (cfg.bind === '0.0.0.0' && (typeof cfg.token !== 'string' || !/^[a-zA-Z0-9_-]{32,256}$/.test(cfg.token)))
    fail('a non-loopback bind needs a random token (32 to 256 URL-safe characters)');
  if (cfg.fallback != null) validateFallback(cfg.fallback);
  if (cfg.denseHistory !== undefined && typeof cfg.denseHistory !== 'boolean') fail('denseHistory must be true or false');
  if (cfg.combineAccounts !== undefined && typeof cfg.combineAccounts !== 'boolean') fail('combineAccounts must be true or false');
  presets(cfg.overflow);
  if (cfg.readRoutes !== undefined) readRoutes(cfg);
  const http = cfg.http ?? [], ws = cfg.ws ?? [];
  if (!Array.isArray(http)) fail('http must be a list');
  if (!Array.isArray(ws)) fail('ws must be a list');
  if (cfg.replaceDefaults && !http.length) fail('http must list at least one upstream when replaceDefaults is true');
  http.forEach((u, i) => {
    const at = `http[${i}]`;
    if (!u || typeof u !== 'object' || Array.isArray(u)) fail(`${at} must be an object`);
    for (const k of Object.keys(u)) if (!HTTP_FIELDS.has(k)) fail(`${at} has an unknown field "${k}"`);
    if (typeof u.name !== 'string' || !/^[\w.-]{1,32}$/.test(u.name)) fail(`${at}.name must be 1 to 32 letters, digits, dots, dashes or underscores`);
    if (!isUrl(u.url, ['http:', 'https:'])) fail(`${at}.url (${u.name}) must be an http:// or https:// URL`);
    if (!positive(u.rps)) fail(`${at}.rps (${u.name}) must be a positive number`);
    for (const k of ['methodRps', 'burst']) if (u[k] !== undefined && !positive(u[k])) fail(`${at}.${k} (${u.name}) must be a positive number`);
    if (u.history !== undefined && typeof u.history !== 'boolean') fail(`${at}.history (${u.name}) must be true or false`);
    if (u.only !== undefined) methods(u.only, `${at}.only (${u.name})`);
    if (u.except !== undefined) methods(u.except, `${at}.except (${u.name})`);
    if (u.dailyCap !== undefined && !(Number.isInteger(u.dailyCap) && u.dailyCap > 0)) fail(`${at}.dailyCap (${u.name}) must be a positive whole number`);
    if (u.windowSecs !== undefined && !positive(u.windowSecs)) fail(`${at}.windowSecs (${u.name}) must be a positive number`);
    if (u.methodMax !== undefined && !(Number.isInteger(u.methodMax) && u.methodMax > 0)) fail(`${at}.methodMax (${u.name}) must be a positive whole number`);
    if (u.maxInflight !== undefined && !(Number.isInteger(u.maxInflight) && u.maxInflight > 0)) fail(`${at}.maxInflight (${u.name}) must be a positive whole number`);
    if (u.totalMax !== undefined && !(Number.isInteger(u.totalMax) && u.totalMax > 0)) fail(`${at}.totalMax (${u.name}) must be a positive whole number`);
    if (u.relay !== undefined && typeof u.relay !== 'boolean') fail(`${at}.relay (${u.name}) must be true or false`);
    if (u.relay && u.only && (u.only.length !== 1 || u.only[0] !== 'sendTransaction')) fail(`${at}.only (${u.name}) of a relay can only be ["sendTransaction"]`);
  });
  ws.forEach((u, i) => { if (!isUrl(u, ['ws:', 'wss:'])) fail(`ws[${i}] must be a ws:// or wss:// URL`); });
  if (cfg.tunnelDecline !== undefined) methods(cfg.tunnelDecline, 'tunnelDecline', { empty: true });
  if (cfg.jito !== undefined && typeof cfg.jito !== 'boolean') fail('jito must be true or false');
  // How long a tunnel caller waits for a free slot before it is sent to its fallback. 0 sends it at once.
  if (cfg.tunnelWaitMs !== undefined && !(Number.isInteger(cfg.tunnelWaitMs) && cfg.tunnelWaitMs >= 0 && cfg.tunnelWaitMs <= 60_000)) fail('tunnelWaitMs must be a whole number of milliseconds from 0 to 60000');
  return cfg;
}

// The upstream list to run with: the defaults (or the caller's), plus or replaced by the file's.
export function loadUpstreams(dataDir, { http = DEFAULT_UPSTREAMS, ws = DEFAULT_WS } = {}) {
  const file = join(dataDir, 'upstreams.json');
  if (!existsSync(file)) return { combineAccounts: true, http, ws, tunnelDecline: DEFAULT_TUNNEL_DECLINE };
  let cfg;
  // JSON.parse quotes the text around a mistake, which could be a key.
  try { cfg = JSON.parse(readFileSync(file, 'utf8')); } catch { fail('is not valid JSON'); }
  validateConfig(cfg);
  const extra = (cfg.http || []).map(u => ({ history: false, ...u, ...(u.relay ? { only: ['sendTransaction'] } : {}), methodRps: u.methodRps ?? u.rps, burst: u.burst ?? Math.max(1, Math.ceil(u.rps)) }));
  // "jito": false takes the two default Jito relays out; replaceDefaults takes them out with the rest.
  const base = cfg.jito === false ? http.filter(u => !(u.relay && DEFAULT_RELAY_NAMES.has(u.name))) : http;
  const outHttp = cfg.replaceDefaults ? extra : [...base, ...extra];
  if (cfg.overflow?.length) presets(cfg.overflow, outHttp, Number(process.env.HOMERPC_PORT || 8899));
  const names = new Set();
  for (const u of outHttp) { if (names.has(u.name)) fail(`two upstreams are named "${u.name}"`); names.add(u.name); }
  const outWs = cfg.ws?.length ? (cfg.replaceDefaults ? cfg.ws : [...ws, ...cfg.ws]) : ws;
  return {
    http: outHttp, ws: outWs, tunnelDecline: cfg.tunnelDecline ?? DEFAULT_TUNNEL_DECLINE,
    ...(cfg.denseHistory ? { denseHistory: true } : {}),
    ...(cfg.readRoutes?.length ? { readRoutes: readRoutes({ ...cfg, http: outHttp, ws: outWs }) } : {}),
    combineAccounts: cfg.combineAccounts ?? true,
    ...(cfg.overflow?.length ? { overflow: cfg.overflow } : {}),
    ...(cfg.fallback ? { fallback: cfg.fallback } : {}),
    ...(cfg.bind ? { bind: cfg.bind, token: cfg.token } : {}),
    ...(cfg.tunnelWaitMs !== undefined ? { tunnelWaitMs: cfg.tunnelWaitMs } : {}),
  };
}

export const hostOf = url => { try { return new URL(url).host; } catch { return 'invalid'; } };
