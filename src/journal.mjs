import { JournalStore } from './journal-store.mjs';
import { decodeTrades, poolMints } from './journal-decode.mjs';
import { TRACK_CFG } from './tracker.mjs';
import { BusyError } from './pool.mjs';

const BG = { priority: 'background', maxWaitMs: 0 };
const FINAL = { ...TRACK_CFG, commitment: 'finalized' };
const slotOK = n => Number.isSafeInteger(n) && n >= 0;
const OVERLAP = 16;
const check = (ok, message) => { if (!ok) throw Error(message); };

// No sockets or independent rate limiter. One background worker rotates across active tracks.
// A failed journal must never fail the subscription, the existing tracker, or /status.
export class TradeJournal {
  constructor({ file, gateway, log = () => {}, tickMs = 1000, scanMs = 15_000, pageSize = 500, ...limits }) {
    Object.assign(this, { gateway, log, scanMs, pageSize });
    this.active = new Map();
    this.pools = new Map();
    this.safe(() => { this.store = new JournalStore(file, limits); });
    if (tickMs && this.store) {
      this.timer = setInterval(() => this.tick(), tickMs);
      this.timer.unref();
    }
  }

  safe(fn) {
    try { return fn(); } catch (e) {
      this.error = e.code || 'journal storage failure';
      this.log('journal: ' + this.error);
    }
  }

  track(mint, slot = null, trades = false) {
    if (trades && this.active.has(mint)) this.active.get(mint).trades = true;
    if (!this.store || this.active.has(mint)) return;
    this.safe(() => {
      this.store.begin(mint, slotOK(slot) ? Math.max(0, slot - OVERLAP) : null, this.active);
      this.active.set(mint, { mint, trades, next: 0, since: this.store.coin(mint).touched });
    });
  }

  untrack(mint) { this.active.delete(mint); }

  // Called before tracker deduplication, including delivery by the hub's repair path.
  observe(mint, frame, source = 'live') {
    const slot = frame?.context?.slot, v = frame?.value, sig = v?.signature;
    if (!slotOK(slot) || !sig || !this.store) return;
    this.track(mint, slot);
    if (!this.active.has(mint)) return;
    const s = this.store;
    this.safe(() => {
      const c = s.coin(mint), old = s.row(mint, sig);
      if (old && (!old.hole || old.phase === 'removed')) return;
      // A hub repair can race the finalized walk. Accept matching evidence but never
      // downgrade a finalized signature or resurrect an orphaned branch.
      if (old?.phase === 'finalized') {
        if (old.slot === slot && v.err === null)
          s.write(mint, () => this.decode({ ...old, source, received: Date.now(), retry: 0 }, v));
        return;
      }
      if (slot < c.start && c.trimmed) return;
      s.write(mint, () => {
        if (c.start == null || slot < c.start) {
          const elapsed = c.start == null ? Math.ceil((Date.now() - this.active.get(mint).since) / 300) : 0;
          s.q('UPDATE coins SET start=?,through=NULL WHERE mint=?').run(Math.max(0, slot - OVERLAP - elapsed), mint);
          this.active.get(mint).scan = null;
        }
        const row = { ...old, mint, sig, slot, position: old?.slot === slot ? old.position : null, phase: 'confirmed', source, received: Date.now(), retry: 0 };
        this.decode(row, v, null, c.through != null && slot <= c.through);
      });
    });
  }

  decode(row, v, body, verify = false) {
    const decoded = v.err === undefined ? { hole: 'missingError' } : decodeTrades(row.mint, v, this.pools, body);
    const hole = verify ? 'verify' : decoded.hole;
    this.store.put({ ...row, position: row.position ?? body?.transactionIndex, logs: JSON.stringify(v.logs ?? null), err: v.err == null ? null : JSON.stringify(v.err),
      hole, pools: decoded.pools ? JSON.stringify(decoded.pools) : null }, decoded.trades ?? []);
  }

  // Comparison uses successful tracker reads (including warm cache hits) inside the journal window.
  // Never infer a journal success from a tracker success.
  stored(mint, sig, body) {
    if (!this.active.has(mint) || !slotOK(body?.slot)) return;
    const s = this.store;
    this.safe(() => {
      const c = s.coin(mint);
      if (c.start == null || body.slot < c.start) return;
      const old = s.row(mint, sig);
      if (old) s.q('UPDATE evidence SET tracked=1, position=COALESCE(position,?) WHERE mint=? AND sig=? AND slot=?')
        .run(body.transactionIndex ?? null, mint, sig, body.slot);
      else s.write(mint, () => s.put({ mint, sig, slot: body.slot, phase: 'confirmed', source: 'tracker',
        tracked: 1, position: body.transactionIndex, hole: 'verify', received: Date.now(), retry: Date.now() + 15_000 }, []));
    });
  }

  async read(t, method, params) {
    const pool = this.gateway.pool;
    if (!pool.room(method, 'background')) throw new BusyError(method);
    const res = await pool.call(method, params, { ...BG, historyOnly: true });
    check(this.active.get(t.mint) === t, 'track ended');
    check(!res.error && res.result != null, method + ' unavailable');
    return res.result;
  }

  async scan(t) {
    const { mint } = t, s = this.store;
    if (!t.scan) {
      const head = await this.read(t, 'getSlot', [{ commitment: 'finalized' }]);
      check(slotOK(head), 'invalid finalized slot');
      const c = s.coin(mint), upper = head - 4;
      // Socket heartbeat may be missing at ack. Include time spent waiting for first capacity.
      const start = c.start ?? Math.max(0, upper - OVERLAP - Math.ceil((Date.now() - t.since) / 300));
      if (c.start == null) s.q('UPDATE coins SET start=? WHERE mint=?').run(start, mint);
      if (upper < start || upper < c.through) return;
      t.scan = { upper, from: Math.max(start, (c.through ?? start) - OVERLAP + 1), rows: new Map(), last: Infinity };
    }
    const a = t.scan;
    const page = await this.read(t, 'getSignaturesForAddress', [mint, { commitment: 'finalized', minContextSlot: a.upper,
      limit: this.pageSize, ...(a.before ? { before: a.before } : {}) }]);
    check(t.scan === a && Array.isArray(page) && page.length <= this.pageSize, 'invalid or superseded signature page');
    for (const r of page) {
      check(slotOK(r?.slot) && r.slot <= a.last && typeof r.signature === 'string' && r.signature &&
        r.err !== undefined && !a.rows.has(r.signature) && r.signature !== a.before, 'invalid signature order or row');
      a.last = r.slot;
      if (r.slot >= a.from && r.slot <= a.upper) a.rows.set(r.signature, r);
    }
    check(a.rows.size <= 30_000, 'scan exceeds 30000 signatures');
    if (page.length === this.pageSize && a.last >= a.from) {
      a.before = page.at(-1).signature;
      return;
    }
    s.write(mint, () => {
      const start = s.coin(mint).start;
      for (const r of a.rows.values()) if (r.slot >= start) this.finalize(mint, r);
      const unseen = s.q(`SELECT sig FROM evidence WHERE mint=? AND phase='confirmed' AND slot BETWEEN ? AND ?`)
        .all(mint, a.from, a.upper);
      for (const { sig } of unseen)
        s.q("UPDATE evidence SET hole='verify',retry=0 WHERE mint=? AND sig=?").run(mint, sig);
      s.q('UPDATE coins SET through=? WHERE mint=?').run(a.upper, mint);
    });
    t.scan = null;
  }

  finalize(mint, r) {
    const s = this.store, sig = r.signature, old = s.row(mint, sig);
    if (old?.phase === 'finalized' && old.slot === r.slot && !!old.err === !!r.err) {
      if (old.position == null && r.transactionIndex != null)
        s.q('UPDATE evidence SET position=? WHERE mint=? AND sig=?').run(r.transactionIndex, mint, sig);
      return;
    }
    const same = old?.slot === r.slot && old.phase !== 'removed' && !old.err;
    const row = { mint, sig, slot: r.slot, phase: 'finalized', source: 'history', received: Date.now(),
      blockTime: r.blockTime, position: r.transactionIndex ?? (same ? old.position : null), tracked: old?.tracked, needed: old?.needed };
    if (r.err != null) {
      const evidence = old?.slot === r.slot ? { logs: old.logs, source: old.source, received: old.received } : {};
      s.put({ ...row, ...evidence, err: JSON.stringify(r.err) }, []);
    } else if (same && old.logs && !old.hole) {
      s.put({ ...old, ...row, source: old.source, received: old.received });
    } else if (same && old.logs) {
      this.decode({ ...row, source: old.source, received: old.received }, { logs: JSON.parse(old.logs), err: null });
    } else s.put({ ...row, hole: 'missingLogs' }, []);
  }

  async verify(t, r) {
    const { mint } = t, s = this.store, c = s.coin(mint);
    if (c.through == null || r.slot > c.through) return;
    const rows = s.q("SELECT sig FROM evidence WHERE mint=? AND hole='verify' AND slot<=? ORDER BY slot,received,sig LIMIT 256").all(mint, c.through);
    const result = await this.read(t, 'getSignatureStatuses', [rows.map(x => x.sig), { searchTransactionHistory: true }]);
    check(result.context?.slot >= c.through && Array.isArray(result.value) && result.value.length === rows.length, 'incomplete statuses');
    s.write(mint, () => rows.forEach(({ sig }, i) => {
      const old = s.row(mint, sig), status = result.value[i];
      if (old?.hole !== 'verify') return;
      if (status === null) s.put({ ...old, phase: 'removed', hole: null }, []);
      else if (status?.confirmationStatus === 'finalized' && slotOK(status.slot) && status.err !== undefined)
        this.finalize(mint, { ...status, signature: sig });
    }));
  }

  oldestTradeRepair() {
    let first;
    for (const t of this.active.values()) {
      if (!t.trades) continue;
      const r = this.store.oldest(t.mint, Date.now());
      if (r && (!first || r.slot < first.r.slot || (r.slot === first.r.slot && r.received < first.r.received))) first = { t, r };
    }
    return first;
  }

  hasTradeRepair() { return this.safe(() => !!this.oldestTradeRepair()); }

  async fill(t, oldest) {
    const { mint } = t, s = this.store;
    const r = oldest ?? s.due(mint, Date.now());
    if (!r) return;
    const defer = ms => s.q('UPDATE evidence SET retry=? WHERE mint=? AND sig=?').run(Date.now() + ms, mint, r.sig);
    defer(5000);
    if (r.hole === 'verify') return this.verify(t, r);
    if (r.hole === 'pool') {
      const missing = JSON.parse(r.pools).filter(k => !this.pools.has(k)).slice(0, 100);
      if (missing.length) {
        const reply = await this.read(t, 'getMultipleAccounts', [missing, { commitment: 'finalized', encoding: 'base64' }]);
        check(reply.value?.length === missing.length, 'invalid pool reply');
        missing.forEach((key, i) => {
          const pair = poolMints(reply.value[i]);
          if (pair) {
            if (this.pools.size >= 512) this.pools.delete(this.pools.keys().next().value);
            this.pools.set(key, pair);
          }
        });
      }
      const current = s.row(mint, r.sig);
      if (current?.hole !== 'pool') return;
      const body = current.needed ? this.gateway.cache.peek(r.sig, FINAL) : null;
      s.write(mint, () => this.decode({ ...current, retry: Date.now() + 15_000 },
        { logs: JSON.parse(current.logs), err: null }, body?.slot === current.slot ? body : null));
      return;
    }
    if (r.phase !== 'finalized') return;
    const matches = b => b?.slot === r.slot && b.transaction?.signatures?.[0] === r.sig && b.meta?.err === null;
    let body = this.gateway.cache.peek(r.sig, TRACK_CFG);
    if (!r.needed) s.write(mint, () => s.put({ ...r, needed: 1, retry: Date.now() + 5000 }));
    if (!matches(body)) {
      if (!this.gateway.pool.room('getTransaction', 'background')) { if (t.trades) defer(0); return; }
      s.q('UPDATE coins SET requests=requests+1 WHERE mint=?').run(mint);
      // The transaction cache is keyed by signature and encoding, not slot. Do not
      // ask the same stale cache entry to resolve a signature that changed forks.
      const res = body
        ? await this.gateway.pool.call('getTransaction', [r.sig, FINAL], { ...BG, historyOnly: true })
        : await this.gateway.transaction([r.sig, FINAL], BG);
      if (this.active.get(mint) !== t) return;
      body = res.result;
    }
    const current = s.row(mint, r.sig);
    if (!matches(body) || current?.slot !== r.slot || !current.hole) return;
    s.write(mint, () => this.decode({ ...current, source: 'body', retry: Date.now() + 300_000 },
      { logs: body.meta.logMessages, err: null }, body));
  }

  async tick() {
    if (this.busy || !this.active.size) return;
    this.busy = true;
    const t = this.active.values().next().value;
    this.active.delete(t.mint);
    this.active.set(t.mint, t);
    try {
      if (t.next <= Date.now()) {
        try {
          await this.scan(t);
          t.next = Date.now() + (t.scan ? 0 : this.scanMs);
          t.scanError = null;
        } catch (e) {
          // A multi-page catch-up can span many rate windows. No page has been
          // consumed on BusyError, so continue at the same before cursor next time.
          if (!(e instanceof BusyError)) t.scan = null;
          t.scanError = e instanceof BusyError ? 'waiting for spare capacity' : e.message;
          t.next = Date.now() + 3000;
        }
      }
      if (this.active.get(t.mint) !== t) return;
      // Drain cached repairs together. Spend at most one network turn per tick.
      for (let i = 0; i < 16; i++) {
        const job = this.oldestTradeRepair();
        if (!job) {
          if (!i && !t.trades) { await this.fill(t); t.fillError = null; }
          break;
        }
        const { r, t: target } = job;
        const cached = r.phase === 'finalized' && !['pool', 'verify'].includes(r.hole) && this.gateway.cache.peek(r.sig, TRACK_CFG);
        try {
          await this.fill(target, r);
          target.fillError = null;
        } catch (e) {
          target.fillError = e.message;
          break;
        }
        if (!this.store || !cached || cached.slot !== r.slot || cached.transaction?.signatures?.[0] !== r.sig || cached.meta?.err !== null) break;
      }
    } catch (e) { t.fillError = e.message; }
    finally { this.busy = false; }
  }

  page(mint, options) {
    if (!this.store) throw { code: -32000, message: 'homerpcJournal unavailable' };
    return this.store.page(mint, options);
  }

  follow(mint, options) {
    const page = this.page(mint, options);
    const { start, intervals } = page.coverage;
    // Never advance settlement past a hole or ahead of an unread tombstone.
    const finalizedThrough = !page.hasMore && start != null && intervals[0]?.[0] === start ? intervals[0][1] : null;
    return { ...page, finalizedThrough, tracking: this.active.has(mint) };
  }

  status() {
    const tracked = this.safe(() => [...this.active.values()].map(t => ({ ...this.store.stats(t.mint),
      tradesOnly: !!t.trades, scanning: !!t.scan, lastError: t.scanError || t.fillError || null })));
    return { mode: 'shadow', error: this.error ?? null, tracked: tracked ?? [] };
  }

  stop() {
    clearInterval(this.timer);
    this.active.clear();
    this.safe(() => this.store?.close());
    this.store = null;
  }
}
