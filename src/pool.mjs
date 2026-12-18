import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

// Free upstream pool. Stays inside each provider's limits: it queues, it never rotates IPs or keys to dodge them.
// solana: limits are a count per 10 s per method, stated on every answer in x-ratelimit-method-limit and
//   x-ratelimit-method-remaining (measured 2026-11-10): 10 for getTransaction, getSignaturesForAddress,
//   getSignatureStatuses, getProgramAccounts, getTokenAccountsByOwner and getBlockTime; 20 getRecentPrioritizationFees;
//   50 getAccountInfo and getMultipleAccounts; 100 getLatestBlockhash; 150 getSlot, getBalance, getTokenSupply and
//   simulateTransaction; 0 getTokenLargestAccounts. 250 a second in all (x-ratelimit-rps-limit). A refused call counts
//   against the window, so a caller that keeps asking stays locked out: at 2 getTransaction a second exactly 10 were
//   answered, then 429 to the end. So the pool keeps a log per method (windowSecs) and never sends the 11th; the
//   maximum starts at methodMax and follows the header. Full history (a 09-28 coin back to its first tx).
// publicnode (2026-11-07): 40 getTransaction in a row, no 429. Recent history only, no indexed calls in that sample.
// Relays take a sendTransaction and nothing else, and never simulate. Jito's block engines, measured 2026-11-10:
// no key, Salt Lake City 35 to 243 ms and New York 287 ms from this PC, base64 and base58 both accepted, an unfunded
// transaction got its signature back, 1 request a second per region, then 429 with "Retry after <n>ms".
const relay = (name, region) => ({ name, url: `https://${region}.mainnet.block-engine.jito.wtf/api/v1/transactions`, rps: 0.9, methodRps: 0.9, burst: 1, history: false, relay: true, only: ['sendTransaction'] });
export const DEFAULT_RELAYS = [relay('jito-slc', 'slc'), relay('jito-ny', 'ny')];
export const DEFAULT_UPSTREAMS = [
  // maxInflight: the endpoint also allows 40 connections (x-ratelimit-conn-limit) and 40 new ones per window
  // (x-ratelimit-connrate-limit). 60 getBalance at once, well inside the stated 150, got 49 refused on 2026-11-10.
  // totalMax: every method together. 45 getBalance one after another, on one connection or on a new one each, got
  // 40 answers and then "Connection rate limits exceeded" (2026-11-10), while getBalance alone states 150.
  { name: 'solana', url: 'https://api.mainnet-beta.solana.com', rps: 40, burst: 40, windowSecs: 10, methodMax: 10, totalMax: 40, maxInflight: 8, history: true },
  ...DEFAULT_RELAYS,
];

// A short-history upstream can answer these with a partial list that looks complete, so they only leave
// the history upstreams when those are unreachable.
const HISTORY_ONLY = new Set(['getSignaturesForAddress', 'getBlock', 'getBlocks']);
const SLOW = new Set(['getProgramAccounts', 'getBlock', 'getTokenLargestAccounts']);
const NO_RETRY = new Set(['sendTransaction', 'requestAirdrop']);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const today = () => new Date().toISOString().slice(0, 10);
// A background call (sweeps, bulk pages) leaves this many tokens in each bucket, or min(2, max - 1) of a method's
// window, so live and normal calls never queue behind it. Past MAX_WAITING queued callers a new call fails at once instead of piling up.
const RESERVE = 2, MAX_WAITING = 2000;
const SEND_WAIT_MS = 1_500, RPC_ERROR_GRACE_MS = 2_000;
// A relay answers within RELAY_TIMEOUT_MS or not at all. Its 429 says how long to back off ("Retry after 1000ms",
// growing with repeated hits); without that, RELAY_COOL_MS. Never longer than RELAY_COOL_MAX_MS.
const RELAY_TIMEOUT_MS = 5_000, RELAY_COOL_MS = 2_000, RELAY_COOL_MAX_MS = 30_000;
export const relayCooldown = text => Math.min(RELAY_COOL_MAX_MS, Number(/retry after (\d+)\s*ms/i.exec(text || '')?.[1]) || RELAY_COOL_MS);

export class Bucket {
  constructor(rate, burst = rate, now = Date.now) { Object.assign(this, { rate, burst, now, tokens: burst, at: now() }); }
  refill() { const t = this.now(); this.tokens = Math.min(this.burst, this.tokens + (t - this.at) / 1000 * this.rate); this.at = t; }
  ready(keep = 0) { this.refill(); return this.tokens >= 1 + Math.min(keep, Math.max(0, this.burst - 1)); }
  spend() { this.tokens -= 1; }
}

// A method limited to a count per window (windowSecs): a log of send times. A refused call counts against the window
// on the endpoint too, so the call past the maximum must never leave.
//
// The endpoint is a sliding-window counter. Probed 2026-11-10 (10 getTransaction at once, then single calls): refused
// at +5.1 s and +10.7 s, then remaining 1 at +13 s, 3 at +16 s, 6 at +20 s, 9 at +31 s. It counts in fixed 10 s
// windows and estimates `previous window count x (1 - part of the current window elapsed) + current window count`.
// Where its windows start is not known here, so the estimate used is the largest over every possible start, computed
// from the log, and a call goes only while `largest + 1 <= max - WINDOW_MARGIN` (a window of 1 has no margin, or
// nothing could ever go). The largest never rises without a new send, so checking at send time is enough.
//
// Exact rather than sampled: between two log events the estimate rises with the window start, so the largest is at a
// start just before an entry leaves the current window (start = entry time) or the previous one (start = entry time +
// window), or at the start `now`. Those are all the candidates.
//
// Measured 2026-11-10 by the reviewer with the same model sampled every 250 ms (read-only, real endpoint):
// getTransaction (method 10, all methods 40): 45 calls in 51.3 s, 0 refused, 0.86 a second steady, lowest remaining 1.
// getBalance (method 150, all methods 40): 110 calls in 28.1 s, 0 refused, 3.86 a second steady. The fade model it
// replaces gave about 0.63 and 2.7.
//
// Cost: the log holds two windows of sends (a few hundred for a 150 method). The estimate is O(n log n) with binary
// searches over the sorted log, and is cached until the next send or for ESTIMATE_CACHE_MS: waiters poll every 20 to
// 50 ms, and a cached value can only be too high, never too low, because the estimate only falls with time.
const WINDOW_MARGIN = 0.5, ESTIMATE_CACHE_MS = 25;
export class RateWindow {
  constructor(max, ms, now = Date.now) { Object.assign(this, { max, ms, now, times: [], version: 0, cache: null }); }
  // Entries at or after s, in the sorted log.
  from(s) {
    let lo = 0, hi = this.times.length;
    while (lo < hi) { const mid = (lo + hi) >> 1; if (this.times[mid] < s) lo = mid + 1; else hi = mid; }
    return this.times.length - lo;
  }
  // The largest estimate any placement of the endpoint's windows could give now.
  estimate() {
    const t = this.now(), c = this.cache;
    if (c && c.version === this.version && t >= c.t && t - c.t < ESTIMATE_CACHE_MS) return c.est;
    const W = this.ms;
    let drop = 0;
    while (drop < this.times.length && t - this.times[drop] >= 2 * W) drop++;
    if (drop) this.times.splice(0, drop);
    let worst = 0;
    const at = s => {
      if (s > t || s <= t - W) return;
      const cur = this.from(s), prev = this.from(s - W) - cur;
      const e = prev * (1 - (t - s) / W) + cur;
      if (e > worst) worst = e;
    };
    at(t);
    for (const x of this.times) { at(x); at(x + W); }
    this.cache = { version: this.version, t, est: worst };
    return worst;
  }
  ready(keep = 0) {
    const margin = this.max > 1 ? WINDOW_MARGIN : 0;
    return this.estimate() + 1 <= this.max - margin - Math.min(keep, Math.max(0, this.max - 1)) + 1e-9;
  }
  used() { return this.estimate(); }
  spend() { this.pad(1); }
  // Counts n more sends as made now (another program on this IP, or a 429 that says the window is spent). An entry
  // stamped now is in the current window for every placement, so the estimate rises by exactly n.
  pad(n) {
    if (n <= 0) return;
    const t = this.now();
    // The log stays sorted even if the clock steps back.
    const at = this.times.length && this.times.at(-1) > t ? this.times.at(-1) : t;
    for (let i = 0; i < n; i++) this.times.push(at);
    this.version++;
  }
  fill() { this.pad(Math.ceil(this.max - this.estimate())); }
}

class Upstream {
  constructor(cfg, now = Date.now) {
    Object.assign(this, cfg);
    this.now = now;
    this.all = new Bucket(cfg.rps, cfg.burst ?? cfg.rps, now);
    this.methods = new Map();
    this.windows = new Map();       // method -> Window, for an upstream with windowSecs
    // All methods together, per window (Solana: 40, x-ratelimit-connrate-limit; past it "Connection rate limits
    // exceeded"). Only with windowSecs and totalMax.
    this.total = cfg.windowSecs && cfg.totalMax ? new RateWindow(cfg.totalMax, cfg.windowSecs * 1000, now) : null;
    this.coolUntil = new Map();     // method -> time; '*' covers the whole upstream
    this.blocked = new Map();       // method -> time this upstream refuses it
    this.stats = { ok: 0, limited: 0, failed: 0 };
    if (this.relay) Object.assign(this.stats, { relayed: 0, lastResort: 0 });
    this.waiters = new Set();
    this.lastUsed = 0;
    this.inflight = 0;   // requests sent and not yet answered; maxInflight caps them
    this.netFails = 0;   // network failures in a row
  }
  // An unreachable upstream would otherwise be retried every second by whatever call comes next.
  netDown() {
    this.netFails++;
    this.coolUntil.set('*', this.now() + Math.min(1_000 * 2 ** (this.netFails - 1), 15_000));
  }
  answered() { this.netFails = 0; }
  bucket(m) {
    if (this.windowSecs) {
      if (!this.windows.has(m)) this.windows.set(m, new RateWindow(this.methodMax ?? 10, this.windowSecs * 1000, this.now));
      return this.windows.get(m);
    }
    if (!this.methods.has(m)) this.methods.set(m, new Bucket(this.methodRps, this.burst ?? this.methodRps, this.now));
    return this.methods.get(m);
  }
  // The endpoint states its limits on every answer. The stated maximum replaces ours; 0 means switched off, treated
  // like a refusal. A `remaining` below what our own log implies (another program on this IP) pads the log to match.
  learn(m, headers) {
    if (!this.windowSecs) return;
    const w = this.bucket(m);
    const limit = headers.get('x-ratelimit-method-limit'), left = headers.get('x-ratelimit-method-remaining');
    if (limit !== null && limit !== '' && Number.isInteger(Number(limit)) && Number(limit) >= 0) {
      w.max = m === 'getBlock' && this.blockCeiling ? Math.min(this.blockCeiling, Number(limit)) : Number(limit);
      if (w.max === 0) this.blocked.set(m, this.now() + 3_600_000);
    }
    if (left !== null && left !== '' && Number.isFinite(Number(left))) {
      const implied = w.max - w.used();
      if (Number(left) < implied) w.pad(Math.ceil(implied - Math.max(0, Number(left))));
    }
    // Its remaining stayed at 39 while 40 calls went through (probed 2026-11-10), so only the limit is read.
    const total = headers.get('x-ratelimit-connrate-limit');
    if (this.total && total && Number.isInteger(Number(total)) && Number(total) > 0) this.total.max = Number(total);
  }
  // A 429: that window is spent, whatever our count said. "Connection rate limits exceeded" is the upstream-wide one.
  limited(m, msg = '') {
    if (!this.windowSecs) return;
    if (this.total && /connection rate/i.test(msg)) this.total.fill(); else this.bucket(m).fill();
  }
  refuses(m) { return (this.blocked.get(m) || 0) > this.now(); }
  // `only` limits an upstream to those methods, `except` takes methods away.
  serves(m) { return (!this.only || this.only.includes(m)) && !(this.except || []).includes(m); }
  // 0: named for this method in `only`; 1: general; 2: capped general, used when the others are cooling or failed.
  tier(m) { return this.only?.includes(m) ? 0 : this.dailyCap && !this.only ? 2 : 1; }
  ready(m, priority = 'normal') {
    const now = this.now();
    if ((this.coolUntil.get('*') || 0) > now || (this.coolUntil.get(m) || 0) > now) return false;
    if (this.maxInflight && this.inflight >= this.maxInflight) return false;
    const keep = priority === 'background' ? RESERVE : 0;
    return this.all.ready(keep) && (!this.total || this.total.ready(keep)) && this.bucket(m).ready(keep);
  }
  spend(m) { this.all.spend(); this.total?.spend(); this.bucket(m).spend(); this.lastUsed = this.now(); this.inflight++; }
  // A completion frees one in-flight slot. Wake one waiter, preferring foreground
  // work. The normal quota and cooldown checks still run before dispatch.
  waitForSlot(options, ms) {
    return new Promise(resolve => {
      const entry = { options, wake: () => {
        clearTimeout(timer);
        this.waiters.delete(entry);
        resolve();
      } };
      const timer = setTimeout(entry.wake, ms);
      this.waiters.add(entry);
    });
  }
  wakeSlot() {
    let first;
    for (const w of this.waiters) {
      if (w.options.priority !== 'background') return w.wake();
      first ??= w;
    }
    first?.wake();
  }

  // maxBytes: the body is counted while it arrives and dropped past the limit, before anything is parsed.
  async post(method, params, opts = {}) {
    try { return await this.send(method, params, opts); } finally {
      this.inflight = Math.max(0, this.inflight - 1);
      if (this.waiters.size) setImmediate(() => this.wakeSlot());
    }
  }
  async send(method, params, { maxBytes = 0, exact = false } = {}) {
    const r = await fetch(this.url, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
      signal: AbortSignal.timeout(this.relay ? RELAY_TIMEOUT_MS : SLOW.has(method) ? 30_000 : 15_000),
    });
    this.learn(method, r.headers);
    let text, bytes;
    if (maxBytes) {
      if (Number(r.headers.get('content-length')) > maxBytes) { r.body?.cancel().catch(() => {}); throw new TooLargeError(this.name, method, maxBytes); }
      const reader = r.body.getReader(), parts = [];
      bytes = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        bytes += value.length;
        if (bytes > maxBytes) { reader.cancel().catch(() => {}); throw new TooLargeError(this.name, method, maxBytes); }
        parts.push(value);
      }
      text = Buffer.concat(parts).toString();
    } else {
      text = await r.text();
      bytes = text.length;
    }
    let body = null;
    try {
      body = exact ? JSON.parse(text, (_key, value, ctx) =>
        typeof value === 'number' && !Number.isSafeInteger(value) && /^-?\d+$/.test(ctx.source)
          ? JSON.rawJSON(ctx.source) : value) : JSON.parse(text);
    } catch { /* an HTML error page, handled by status */ }
    return { status: r.status, retryAfter: Number(r.headers.get('retry-after')) || 0, body, bytes, text: body ? '' : text.slice(0, 300) };
  }
}

export const sizeText = n => (n >= 2 ** 20 ? `${Math.round(n / 2 ** 20)} MB` : `${n} bytes`);
export class TooLargeError extends Error {
  constructor(name, method, maxBytes) { super(`homerpc: ${name} answered ${method} with more than ${sizeText(maxBytes)}`); this.maxBytes = maxBytes; }
}

// A per-method 429 cools that method; Solana's "Connection rate limits exceeded" covers every method, so the upstream.
const coolScope = (method, msg) => (/connection rate/i.test(msg) ? '*' : method);
const isLimit = (status, msg) => status === 429 || /too many requests|rate limit/i.test(msg);
const isRefusal = (status, msg) => status === 401 || status === 403 || /personal token|paid plan|not available on/i.test(msg);

// No upstream gave an answer (unreachable, HTTP 5xx, refused, none serves it). Marked here, where it is known, not
// from message text: a refusal passes the upstream's own error through. A tunnel caller is sent to its fallback.
const noAnswer = error => ({ error, handBack: 'noAnswer' });

export class BusyError extends Error {
  constructor(method) { super(`homerpc: rate limited on free upstreams for ${method}, retry shortly`); this.code = -32429; }
}

export class Pool {
  constructor(upstreams = DEFAULT_UPSTREAMS, { maxWaitMs = 20_000, usageFile = null, usageSaveMs = 10_000, now = Date.now } = {}) {
    this.upstreams = upstreams.map(u => new Upstream(u, now));
    this.maxWaitMs = maxWaitMs;
    // Calls per UTC day, for upstreams with a dailyCap. Written at most every usageSaveMs and on stop.
    this.usageFile = usageFile;
    this.usage = { day: today(), counts: {} };
    if (usageFile) {
      try { const u = JSON.parse(readFileSync(usageFile, 'utf8')); if (u.day === today() && u.counts) this.usage = u; } catch { /* first run */ }
      this.saver = setInterval(() => this.saveUsage(), usageSaveMs);
      this.saver.unref?.();
    }
    this.waiting = 0;   // callers queued for a token right now
    this.busy = 0;      // BusyErrors thrown
  }

  used(u) {
    if (this.usage.day !== today()) this.usage = { day: today(), counts: {} };
    return this.usage.counts[u.name] || 0;
  }
  capped(u) { return !!u.dailyCap && this.used(u) >= u.dailyCap; }
  count(u) {
    if (!u.dailyCap) return;
    this.usage.counts[u.name] = this.used(u) + 1;
    this.usageDirty = true;
  }
  saveUsage() {
    if (!this.usageFile || !this.usageDirty) return;
    this.usageDirty = false;
    try { mkdirSync(dirname(this.usageFile), { recursive: true }); writeFileSync(this.usageFile, JSON.stringify(this.usage)); } catch { this.usageDirty = true; }
  }
  stop() { clearInterval(this.saver); this.saveUsage(); }

  eligible(u, method) { return !u.refuses(method) && u.serves(method) && !this.capped(u); }

  // Least recently used first within a tier, so load spreads; history upstreams lead for history calls.
  // A relay accepts anything and answers nothing but sends, so it is never a candidate here.
  candidates(method, tried) {
    const live = this.upstreams.filter(u => !u.relay && !tried.has(u) && this.eligible(u, method));
    live.sort((a, b) => (a.tier(method) - b.tier(method)) || (a.lastUsed - b.lastUsed));
    if (!HISTORY_ONLY.has(method)) return live;
    const history = live.filter(u => u.history);
    return history.length ? history : live;
  }

  // True when some upstream that serves the method could send it now at this priority. Lets a caller with work of its
  // own (the hub's sweeps) wait its turn instead of queueing in the pool.
  room(method, priority = 'normal') { return this.candidates(method, new Set()).some(u => u.ready(method, priority)); }

  // Returns { result } or { error }. An upstream's real RPC error is passed through untouched.
  // priority: 'live' and 'normal' take any token; 'background' only one that leaves RESERVE behind.
  // maxBytes: an answer over it is dropped unread and comes back as { error, tooLarge: true }; with it set, a result
  // also carries `bytes`, the size of the answer.
  async call(method, params, options = {}) {
    const { maxWaitMs = this.maxWaitMs, maxBytes = 0 } = options;
    if (this.waiting >= MAX_WAITING) { this.busy++; throw new BusyError(method); }
    let queued = false;
    const queue = on => { if (on !== queued) { this.waiting += on ? 1 : -1; queued = on; } };
    try { return await this.attempt(method, params, maxWaitMs, options, queue, maxBytes); } finally { queue(false); }
  }

  async attempt(method, params, maxWaitMs, options, queue, maxBytes = 0) {
    const deadline = Date.now() + maxWaitMs, tried = new Set(), resets = new Map();
    let fallback = null, lastError = null;
    for (;;) {
      if (options.singleAttempt && tried.size) return noAnswer(lastError ?? { code: -32000, message: 'homerpc: scan unavailable' });
      // A short-history fallback cannot establish the journal's finalized coverage.
      const list = this.candidates(method, tried).filter(u => (!options.historyOnly || u.history) && (!options.combined || u.serves('getAccountInfo')));
      if (!list.length) {
        if (fallback) return fallback;
        if (lastError) return noAnswer(lastError);
        return noAnswer({ code: -32601, message: `homerpc: no free upstream serves ${method}` });
      }
      // A foreground caller can join a background read while it waits for a slot.
      const u = list.find(x => x.ready(method, options.priority));
      if (!u) {
        if (Date.now() >= deadline) { this.busy++; throw new BusyError(method); }
        queue(true);
        const full = list.find(x => x.maxInflight && x.inflight >= x.maxInflight);
        const poll = 20 + Math.random() * 30;
        if (full) await full.waitForSlot(options, poll);
        else await sleep(poll);
        continue;
      }
      queue(false);
      u.spend(method);
      this.count(u);
      let res;
      try { res = await u.post(method, params, { maxBytes, exact: options.exact }); u.answered(); } catch (e) {
        // Another upstream would send the same oversized answer.
        if (e instanceof TooLargeError) { u.answered(); u.stats.ok++; return { error: { code: -32000, message: e.message }, tooLarge: true }; }
        // One reset is routine on the public endpoint, and with one upstream it would fail the call. Reads get a second
        // try; a send goes back to its caller, which knows whether to resend.
        u.stats.failed++;
        u.netDown();
        resets.set(u, (resets.get(u) || 0) + 1);
        if (options.singleAttempt || options.combined || resets.get(u) >= 2 || NO_RETRY.has(method)) tried.add(u);
        lastError = { code: -32000, message: `homerpc: ${u.name} unreachable (${e.cause?.code || e.name})` };
        continue;
      }
      const msg = res.body?.error?.message || '';
      if (isRefusal(res.status, msg)) {
        if (options.singleAttempt) tried.add(u);
        u.blocked.set(method, u.now() + 3_600_000);
        lastError = res.body?.error || { code: -32000, message: `homerpc: ${u.name} refused ${method}` };
        continue;
      }
      if (isLimit(res.status, msg)) {
        if (options.combined || options.singleAttempt) {
          tried.add(u);
          lastError = { code: -32429, message: 'homerpc: upstream rate limited ' + method };
        }
        u.stats.limited++; u.limited(method, msg);
        u.coolUntil.set(coolScope(method, msg), u.now() + (res.retryAfter ? res.retryAfter * 1000 : 10_000));
        continue;
      }
      if (res.status >= 500 || !res.body) {
        u.stats.failed++;
        u.coolUntil.set('*', u.now() + 3_000);
        tried.add(u);
        lastError = { code: -32000, message: `homerpc: ${u.name} HTTP ${res.status}` };
        continue;
      }
      if ((options.combined || options.singleAttempt) && (res.body.id !== 1 || res.body.jsonrpc !== '2.0' || res.status !== 200)) {
        u.stats.failed++;
        return noAnswer({ code: -32000, message: 'homerpc: invalid response envelope' });
      }
      if (res.body.error) {
        // One upstream lacking a method says nothing about the others.
        if (res.body.error.code === -32601) { tried.add(u); u.blocked.set(method, u.now() + 3_600_000); lastError = res.body.error; continue; }
        u.stats.ok++;
        return { error: res.body.error };
      }
      u.stats.ok++;
      // "Not found" from a short-history upstream isn't an answer: ask a history upstream too.
      if (res.body.result === null && !u.history) {
        fallback = { result: null };
        tried.add(u);
        continue;
      }
      return maxBytes ? { result: res.body.result, bytes: res.bytes } : { result: res.body.result };
    }
  }

  // A signed transaction is idempotent, so it goes to every upstream that takes sends, in parallel, each tried once.
  // The first { result } wins. If all fail, an upstream's real RPC error (a simulation failure, say) is more useful to
  // the caller than a network error, so it comes first. A send must not wait on a cooling upstream: one without a token
  // within SEND_WAIT_MS is skipped, and once a real RPC error is in, the rest get RPC_ERROR_GRACE_MS more.
  //
  // Relays accept anything, so they never decide whether a transaction is good:
  // - skipPreflight: true: the caller asked for no simulation, so relays race with the others.
  // - Otherwise the regular upstreams race. Once one returns a signature (its simulation passed), every relay with a
  //   token gets the transaction too, without waiting for them.
  // - A real RPC error from a regular upstream is final, and the transaction never reaches a relay.
  // - When every regular upstream failed without a verdict (unreachable, rate limited, refused), the relays are the
  //   last resort and their signature is the answer.
  // A relay gets [tx, { encoding }] and nothing else, and one without a token is skipped at once.
  async broadcast(method, params = [], { maxWaitMs = this.maxWaitMs } = {}) {
    const regular = this.upstreams.filter(u => !u.relay && this.eligible(u, method));
    const relays = this.upstreams.filter(u => u.relay && this.eligible(u, method));
    if (!regular.length && !relays.length) return noAnswer({ code: -32601, message: `homerpc: no free upstream serves ${method}` });
    const cfg = params[1] && typeof params[1] === 'object' ? params[1] : {};
    const relayParams = cfg.encoding ? [params[0], { encoding: cfg.encoding }] : [params[0]];
    const deadline = Date.now() + Math.min(maxWaitMs, SEND_WAIT_MS);
    const one = u => this.sendOne(u, method, u.relay ? relayParams : params, u.relay ? 0 : deadline);
    // A real RPC error from an upstream (rank 3: a verdict on the transaction) goes back as it is; anything else means
    // no upstream answered, which a tunnel caller takes to its fallback.
    const best = outs => outs.filter(x => x.error).sort((a, b) => b.rank - a.rank)[0];
    const failed = o => (o.rank === 3 ? { error: o.error } : noAnswer(o.error));
    const busy = () => { this.busy++; throw new BusyError(method); };

    if (cfg.skipPreflight === true) {
      const r = await this.race([...regular, ...relays], one);
      if ('result' in r) return { result: r.result };
      return best(r.outs) ? failed(best(r.outs)) : busy();
    }
    const r = await this.race(regular, one);
    if ('result' in r) {
      for (const u of relays) if (u.ready(method, 'live')) { u.stats.relayed++; one(u).catch(() => {}); }
      return { result: r.result };
    }
    const verdict = r.outs.find(x => x.rank === 3);
    if (verdict || !relays.length) return best(r.outs) ? failed(best(r.outs)) : busy();
    const last = await this.race(relays, u => { u.stats.lastResort++; return one(u); }, { onlyReady: method });
    if ('result' in last) return { result: last.result };
    const all = best([...r.outs, ...last.outs]);
    return all ? failed(all) : busy();
  }

  // Runs send(u) on every upstream in parallel. Resolves { result } from the first success, or { outs } once all are in
  // or RPC_ERROR_GRACE_MS after the first real RPC error. onlyReady: skip upstreams without a token for that method.
  race(list, send, { onlyReady = null } = {}) {
    const go = onlyReady ? list.filter(u => u.ready(onlyReady, 'live')) : list;
    const outs = list.filter(u => !go.includes(u)).map(() => ({ busy: true }));
    if (!go.length) return Promise.resolve({ outs });
    return new Promise(resolve => {
      let left = go.length, done = false, grace = null;
      const settle = () => { if (done) return; done = true; clearTimeout(grace); resolve({ outs }); };
      for (const u of go) {
        send(u).catch(e => ({ rank: 0, error: { code: -32603, message: `homerpc: ${e.message}` } })).then(o => {
          if (done) return;
          if ('result' in o) { done = true; clearTimeout(grace); return resolve({ result: o.result }); }
          outs.push(o);
          if (o.rank === 3 && !grace) grace = setTimeout(settle, RPC_ERROR_GRACE_MS);
          if (!--left) settle();
        });
      }
    });
  }

  // One send to one upstream. deadline 0: no waiting for a token. rank orders failures: 3 a real RPC error (a verdict on
  // the transaction), 2 a refusal or limit, 1 a network or HTTP failure.
  async sendOne(u, method, params, deadline) {
    while (!u.ready(method, 'live')) {
      if (!deadline || Date.now() > deadline) return { busy: true };
      await sleep(20 + Math.random() * 30);
    }
    if (this.capped(u)) return { busy: true };
    u.spend(method);
    this.count(u);
    let res;
    try { res = await u.post(method, params); u.answered(); } catch (e) {
      u.stats.failed++;
      u.netDown();
      return { rank: 1, error: { code: -32000, message: `homerpc: ${u.name} unreachable (${e.cause?.code || e.name})` } };
    }
    const msg = res.body?.error?.message || '';
    if (isRefusal(res.status, msg)) {
      u.blocked.set(method, u.now() + 3_600_000);
      return { rank: 2, error: res.body?.error || { code: -32000, message: `homerpc: ${u.name} refused ${method}` } };
    }
    if (isLimit(res.status, msg || res.text)) {
      u.stats.limited++; u.limited(method, msg);
      if (u.relay) u.coolUntil.set('*', u.now() + relayCooldown(msg || res.text));
      else u.coolUntil.set(coolScope(method, msg), u.now() + (res.retryAfter ? res.retryAfter * 1000 : 10_000));
      return { rank: 2, error: { code: -32429, message: `homerpc: ${u.name} rate limited ${method}` } };
    }
    if (res.status >= 500 || !res.body) {
      u.stats.failed++;
      u.coolUntil.set('*', u.now() + 3_000);
      return { rank: 1, error: { code: -32000, message: `homerpc: ${u.name} HTTP ${res.status}` } };
    }
    if (res.body.error) {
      if (res.body.error.code === -32601) { u.blocked.set(method, u.now() + 3_600_000); return { rank: 2, error: res.body.error }; }
      u.stats.ok++;
      // A relay's own error says nothing about the transaction's simulation.
      return { rank: u.relay ? 2 : 3, error: res.body.error };
    }
    u.stats.ok++;
    return { result: res.body.result };
  }

  status() {
    return this.upstreams.map(u => ({ name: u.name, ...(u.relay ? { relay: true } : {}), ...u.stats, ...(u.dailyCap ? { dailyCap: u.dailyCap, usedToday: this.used(u), capped: this.capped(u) } : {}), cooling: [...u.coolUntil].filter(([, t]) => t > u.now()).map(([m]) => m), refuses: [...u.blocked].filter(([, t]) => t > u.now()).map(([m]) => m), ...(u.windowSecs ? { windowSecs: u.windowSecs, limits: Object.fromEntries([...u.windows].map(([m, w]) => [m, { max: w.max, used: Math.round(w.used() * 10) / 10 }])) } : {}), ...(u.total ? { total: { max: u.total.max, used: Math.round(u.total.used() * 10) / 10 } } : {}), ...(u.maxInflight ? { inflight: u.inflight, maxInflight: u.maxInflight } : {}) }));
  }
}
