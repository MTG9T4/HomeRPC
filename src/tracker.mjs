// Tracked addresses: homerpc fetches the body of every transaction on a coin as it lands, so a site's backfill
// (getSignaturesForAddress, then one getTransaction per row) is answered from memory or disk instead of costing one
// free getTransaction each. The public endpoint allows 10 getTransaction per 10 s per IP (stated in its headers,
// measured 2026-11-10) and forgets a call gradually; background work like this keeps 2 free. That leaves about 0.65
// bodies a second for everything homerpc does in the background. So live rows come first, and the warm-up fills in
// behind them, oldest first.
import { existsSync, readFileSync } from 'node:fs';
import { writeJsonAtomic } from './supervise.mjs';
import { BusyError } from './pool.mjs';

const MAX_TRACKED = 5, QUEUE_MAX = 2_000, WARM_ROWS = 1_000, WORKERS = 2, NULL_RETRIES = 4, KNOWN_MAX = 20_000, MAX_HOURS = 168;
// What the sites ask for, so their reads hit the same cache key (signature plus encoding).
export const TRACK_CFG = { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' };
const BACKGROUND = { priority: 'background', maxWaitMs: 60_000 };
const sleep = ms => new Promise(r => setTimeout(r, ms));
const isAddress = v => typeof v === 'string' && /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(v);
const bad = message => ({ code: -32602, message: `homerpc: ${message}` });

export class Tracker {
  // file: where the list is kept (data/tracked.json), null for none. retryMs: between tries of a null answer.
  // resubscribeMs: first wait before a failed resume is tried again.
  constructor({ hub, gateway, journal = null, file = null, log = () => {}, retryMs = 1_500, resubscribeMs = 2_000 }) {
    Object.assign(this, { hub, gateway, journal, file, log, retryMs, resubscribeMs });
    this.list = new Map();   // address -> state
    this.expired = 0;
  }

  // Resolves once the subscription is live. Tracking an address again only moves its end.
  async track(address, { hours = 6, until = null, retry = false, trades = false } = {}) {
    if (!isAddress(address)) throw bad('track needs an address');
    if (until === null && !(typeof hours === 'number' && Number.isFinite(hours) && hours > 0 && hours <= MAX_HOURS)) throw bad(`hours must be a number above 0 and at most ${MAX_HOURS}`);
    if (typeof trades !== 'boolean') throw bad('trades must be true or false');
    if (trades && !this.journal?.store) throw bad('trades requires a working journal');
    const end = until ?? Date.now() + hours * 3_600_000;
    const held = this.list.get(address);
    if (held && held.trades !== trades) throw bad('untrack before changing tracking mode');
    if (held) { this.expireAt(held, end); this.save(); return this.describe(held); }
    if (this.list.size >= MAX_TRACKED) throw bad(`at most ${MAX_TRACKED} tracked addresses; untrack one first`);
    const t = {
      address, trades, until: end, timer: null, stopped: false, workers: 0, warm: [], live: [], known: new Set(),
      stats: { seen: 0, stored: 0, dropped: 0, failed: 0 }, warmup: { rows: 0, queued: 0, held: 0, done: false, error: null },
    };
    t.client = { tradesOnly: trades, send: (m, source) => this.notified(t, m, source) };
    t.subscribed = false; t.resubscribes = 0;
    this.list.set(address, t);   // before the await, so a sixth address cannot slip in meanwhile
    try { await this.subscribe(t); } catch (e) {
      // A resumed address keeps its place and is retried; one asked for now fails back to its caller.
      if (retry && !t.stopped) {
        t.lastError = String(e?.message || e).slice(0, 160);
        this.log(`tracking ${address}: subscription failed on resume (${t.lastError}), retrying`);
        this.expireAt(t, end);
        this.retry(t, this.resubscribeMs);
        return this.describe(t);
      }
      if (this.list.get(address) === t) this.list.delete(address);
      t.stopped = true;
      throw e?.code ? e : { code: -32000, message: `homerpc: ${e?.message || e}` };
    }
    if (t.stopped) throw { code: -32000, message: `homerpc: ${address} was untracked before its subscription was ready` };
    this.expireAt(t, end);
    this.save();
    this.warmUp(t);
    return this.describe(t);
  }

  async subscribe(t) {
    const o = this.hub.open(t.client, 'logsSubscribe', [{ mentions: [t.address] }, { commitment: 'confirmed' }]);
    t.subId = o.id;
    await o.ready;
    t.subscribed = true;
    if (!t.stopped) {
      this.journal?.track(t.address, this.hub.currentSlot?.(o.id), t.trades);
      if (t.trades && !this.journal.active.has(t.address)) {
        this.hub.drop(t.subId);
        t.subscribed = false;
        throw bad('journal could not start');
      }
    }
  }

  // 2 s doubling to 30 s, until it works, its time ends or it is untracked.
  retry(t, ms) {
    clearTimeout(t.retryTimer);
    t.retryTimer = setTimeout(async () => {
      if (t.stopped || this.list.get(t.address) !== t) return;
      t.resubscribes++;
      try { await this.subscribe(t); } catch (e) {
        t.lastError = String(e?.message || e).slice(0, 160);
        return this.retry(t, Math.min(ms * 2, 30_000));
      }
      if (t.stopped) { this.hub.drop(t.subId); return; }
      this.log(`tracking ${t.address}: subscribed after ${t.resubscribes} retries`);
      this.warmUp(t);
    }, ms);
    t.retryTimer.unref?.();
  }

  expireAt(t, until) {
    t.until = until;
    clearTimeout(t.timer);
    t.timer = setTimeout(() => { this.expired++; this.log(`tracking ${t.address} ended after its hours`); this.untrack(t.address); }, Math.max(0, until - Date.now()));
    t.timer.unref?.();
  }

  untrack(address) {
    const t = this.list.get(address);
    if (!t) return false;
    t.stopped = true;
    clearTimeout(t.timer);
    clearTimeout(t.retryTimer);
    this.list.delete(address);
    this.journal?.untrack(address);
    this.hub.drop(t.subId);
    this.save();
    return true;
  }

  // Notifications of the shared subscription, live or replayed by the sweeps. Failed transactions are not fetched.
  notified(t, m, source) {
    const v = m?.params?.result?.value;
    if (t.stopped || !v?.signature) return;
    this.journal?.observe(t.address, m.params.result, source);
    t.stats.seen++;
    if (v.err || t.trades) return;
    if (!this.remember(t, v.signature)) return;
    t.live.push(v.signature);
    this.cap(t);
    this.kick(t);
  }

  remember(t, sig) {
    if (t.known.has(sig)) return false;
    t.known.add(sig);
    if (t.known.size > KNOWN_MAX) for (const k of [...t.known].slice(0, t.known.size - KNOWN_MAX / 2)) t.known.delete(k);
    return true;
  }

  // At most QUEUE_MAX waiting per address; the oldest go first, which are the warm-up rows while any are left.
  cap(t) {
    while (t.warm.length + t.live.length > QUEUE_MAX) {
      if (t.warm.length) t.warm.shift(); else t.live.shift();
      t.stats.dropped++;
    }
  }

  // The site's first walk: the newest 1,000 signatures, oldest first, behind live rows.
  async warmUp(t) {
    if (t.trades) { t.warmup.done = true; return; }
    try {
      const page = await this.gateway.signatures(t.address, { limit: WARM_ROWS, commitment: 'confirmed' }, BACKGROUND);
      if (t.stopped) return;
      t.warmup.rows = page.length;
      const jobs = [];
      for (let i = page.length - 1; i >= 0; i--) {
        const r = page[i];
        if (r.err || !this.remember(t, r.signature)) continue;
        const held = this.gateway.cache.peek(r.signature, TRACK_CFG);
        if (held) { this.journal?.stored(t.address, r.signature, held); t.warmup.held++; continue; }
        jobs.push(r.signature);
      }
      t.warmup.queued = jobs.length;
      t.warm.push(...jobs);
      this.cap(t);
      this.kick(t);
    } catch (e) {
      t.warmup.error = String(e?.rpc?.message || e?.message || e).slice(0, 160);
      this.log(`warm-up for ${t.address} failed: ${t.warmup.error}`);
    } finally { t.warmup.done = true; }
  }

  kick(t) {
    while (t.workers < WORKERS && !t.stopped && (t.warm.length || t.live.length)) {
      t.workers++;
      this.work(t).finally(() => { t.workers--; });
    }
  }

  async work(t) {
    while (!t.stopped) {
      // Live rows first: a site's backfill after a reconnect asks for the newest; old rows wait for spare calls.
      if (!t.live.length && this.journal?.hasTradeRepair?.()) {
        await sleep(250);
        continue;
      }
      const sig = t.live.length ? t.live.shift() : t.warm.shift();
      if (sig === undefined) return;
      await this.fetch(t, sig);
    }
  }

  // Once per signature. A null answer (the backend has not caught up) is tried again up to NULL_RETRIES times.
  async fetch(t, sig) {
    for (let tries = 0; tries <= NULL_RETRIES && !t.stopped;) {
      let res;
      try { res = await this.gateway.transaction([sig, TRACK_CFG], BACKGROUND); } catch (e) {
        if (e instanceof BusyError) { await sleep(1_000); continue; }   // the free limit, not an answer: try again
        if (!t.stopped) { t.stats.failed++; t.lastError = String(e?.message || e).slice(0, 160); }
        return;
      }
      if (res.result) {
        if (!t.stopped) this.journal?.stored(t.address, sig, res.result);
        t.stats.stored++;
        return;
      }
      if (res.error) { t.stats.failed++; t.lastError = String(res.error.message || '').slice(0, 160); return; }
      if (++tries <= NULL_RETRIES) await sleep(this.retryMs);
    }
    if (!t.stopped) t.stats.failed++;
  }

  describe(t) { return { address: t.address, ...(t.trades ? { trades: true } : {}), until: new Date(t.until).toISOString(), hoursLeft: Math.round((t.until - Date.now()) / 360_000) / 10 }; }

  status() {
    return [...this.list.values()].map(t => ({ ...this.describe(t), ...t.stats, subscribed: t.subscribed, resubscribes: t.resubscribes, waiting: t.warm.length + t.live.length, warmup: { ...t.warmup }, ...(t.lastError ? { lastError: t.lastError } : {}) }));
  }

  save() {
    if (!this.file) return;
    try { writeJsonAtomic(this.file, { tracked: [...this.list.values()].map(t => ({ address: t.address, until: t.until, ...(t.trades ? { trades: true } : {}) })) }); } catch (e) { this.log(`tracked.json not written: ${e.code || e.message}`); }
  }

  // Picks the list up after a restart, each address with the time it had left.
  resume() {
    if (!this.file || !existsSync(this.file)) return [];
    let saved = [];
    try { saved = JSON.parse(readFileSync(this.file, 'utf8')).tracked || []; } catch { this.log('tracked.json unreadable, starting with no tracked addresses'); }
    const now = Date.now();
    return saved.filter(x => isAddress(x?.address) && x.until > now).slice(0, MAX_TRACKED).map(x => this.track(x.address, { until: x.until, retry: true, trades: x.trades ?? false }).catch(e => this.log(`resume tracking ${x.address} failed: ${e?.message || e}`)));
  }

  // Stops the workers and timers; the list stays in the file for the next start.
  stop() { for (const t of this.list.values()) { t.stopped = true; clearTimeout(t.timer); clearTimeout(t.retryTimer); } }
}
