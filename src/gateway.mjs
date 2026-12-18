// One JSON-RPC front door: Helius-only methods are rebuilt from standard calls, everything else goes to the pool.
import { DenseHistory } from './dense.mjs';
import { Accounts, accountGroup } from './accounts.mjs';
import { Holders } from './holders.mjs';
import { BusyError } from './pool.mjs';

const NO_SHARE = new Set(['sendTransaction', 'simulateTransaction', 'requestAirdrop']);
const TTL = { getSlot: 400, getBlockHeight: 400, getEpochInfo: 2000, getTokenSupply: 3000, getRecentPrioritizationFees: 2000 };
const NOT_HERE = {
  getAsset: 'needs a DAS index', getAssetsByOwner: 'needs a DAS index; use getTokenAccountsByOwner', getAssetBatch: 'needs a DAS index',
  searchAssets: 'needs a DAS index', getTokenAccounts: 'needs a DAS index without a mint; use getTokenAccountsByOwner',
};
const SIG_PAGE = 1000, WALK_PAGES = 200;   // 200K signatures: far past any launch-window coin
const PAGE_TTL_MS = 2000, PAGE_MAX = 64, PAGE_BYTES = 4 * 2 ** 20;
// Old transactions only come from one upstream, a few per second. Bulk pages yield to live traffic.
const BULK = { maxWaitMs: 120_000, priority: 'background' };
const BULK_WORKERS = 6;
const STATUS_BATCH = 256;   // getSignatureStatuses takes at most 256 signatures
const mintOf = params => (Array.isArray(params) ? params[0] : params)?.mint;
// A mint is rarely write-locked, so its own recent fees read 0. The pump.fun fee recipient is written by every trade.
const FEE_REFERENCE = '62qc2CNXwrYqQScmEdiZFFAnJR262PxWEuNQtxfafNgV';

const inRange = (v, r) => !r || ((r.gte === undefined || v >= r.gte) && (r.gt === undefined || v > r.gt) && (r.lte === undefined || v <= r.lte) && (r.lt === undefined || v < r.lt));
const lowerBound = r => (r ? r.gte ?? r.gt ?? null : null);
const percentile = (sorted, p) => sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor(p / 100 * sorted.length))] : 0;

// Compare the flat options by name without changing what we send. A site's omitted JSON encoding and the
// tracker's explicit one are equivalent. Preserve every other field, including commitment and version.
function requestKey(method, params) {
  if ((method === 'getTransaction' || method === 'getSignaturesForAddress') && Array.isArray(params) && params.length === 2) {
    const [id, cfg] = params;
    if (cfg && typeof cfg === 'object' && !Array.isArray(cfg)) {
      const options = method === 'getTransaction' ? { encoding: 'json', ...cfg } : cfg;
      params = [id, Object.fromEntries(Object.keys(options).sort().map(k => [k, options[k]]))];
    }
  }
  return method + ':' + JSON.stringify(params);
}

export class Gateway {
  constructor({ pool, cache, routes, denseHistory, combineAccounts = false, holderOptions = {}, settleMs = 10_000, now = Date.now }) {
    this.pool = pool;
    this.routes = routes;
    if (combineAccounts) this.accounts = new Accounts(pool);
    this.cache = cache;
    this.holders = new Holders({ pool, ...holderOptions });
    if (denseHistory) {
      this.dense = new DenseHistory(this.holders);
      for (const u of pool.upstreams ?? []) {
        if (u.windowSecs === 10) {
          u.blockCeiling = 6;
          u.bucket('getBlock').max = Math.min(u.blockCeiling, u.bucket('getBlock').max);
        }
      }
    }
    this.settler = setInterval(() => this.settleYoung(), settleMs);
    this.settler.unref?.();
    this.inflight = new Map();
    this.sharing = { joined: 0, promoted: 0 };
    this.now = now;
    this.pages = new Map();
    this.pageBytes = 0;
    this.sharing.pageHits = 0;
    this.ttl = new Map();
    this.walks = new Map();
    this.counts = {};
  }

  // { result } | { error }. An error homerpc made because it could not answer carries handBack: its reason ('noAnswer'
  // from the pool, 'notHere', 'holders'); a tunnel caller is then sent to its fallback (see server.mjs).
  // wait: { maxWaitMs } for the slot, the tunnel caller's shorter wait. Holder calls and bulk history keep their own.
  async rpc(method, params = [], wait = {}) {
    this.counts[method] = (this.counts[method] || 0) + 1;
    if (method === 'getTokenLargestAccounts') return this.holders.largest(params);
    if (method === 'getTokenAccounts' && mintOf(params)) return this.holders.tokenAccounts(params);
    if (NOT_HERE[method]) return { error: { code: -32601, message: `homerpc: ${method} ${NOT_HERE[method]}` }, handBack: 'notHere' };
    if (method === 'getTransactionsForAddress') return this.transactionsForAddress(params, wait);
    if (method === 'getPriorityFeeEstimate') return this.priorityFee(params, wait);
    if (method === 'getTransaction') return this.transaction(params, wait);
    if (method === 'getSignaturesForAddress') return this.signaturesUntil(params, wait);
    if (method === 'sendTransaction') return this.pool.broadcast(method, params, wait);
    if (NO_SHARE.has(method)) return this.pool.call(method, params, wait);
    return this.shared(method, params, wait);
  }

  // Identical calls in flight share one upstream request; a few slow-moving reads also keep a short memory.
  // A caller that joins a call with a shorter slot wait than its own (a tunnel call's 2 s, say) and sees it give up
  // busy tries again with its own wait. One that joins a longer wait simply shares it: a tunnel call can wait as long
  // as the local call it joined.
  shared(method, params, opts = {}) {
    const group = this.accounts?.compatible && method === 'getAccountInfo' && !opts.bypassCombine && accountGroup(params, opts);
    if (group) this.accounts.stats.eligible++;
    const key = group ? 'account:' + group + params[0] : (opts.personal ? 'local/' : '') + requestKey(method, params);
    const now = Date.now(), held = this.ttl.get(key);
    if (held && held.until > now) return Promise.resolve(held.value);
    const wait = opts.maxWaitMs ?? this.pool.maxWaitMs, going = this.inflight.get(key);
    if (going) {
      this.sharing.joined++;
      // A site joining a queued warm-up can spend a reserved slot. Never mutate the caller's shared options.
      if (going.options.priority === 'background' && opts.priority !== 'background') {
        going.options.priority = opts.priority || 'normal';
        this.sharing.promoted++;
      }
      if (going.wait >= wait) return going.p;
      return going.p.catch(e => { if (e instanceof BusyError) return this.shared(method, params, opts); throw e; });
    }
    const options = { ...opts };
    const read = group ? this.accounts.add(group, params, options)
      : method === 'getTransaction' ? this.readTransaction(params, options) : this.read(method, params, options);
    const p = read.then(value => {
      if (TTL[method] && value.result !== undefined) {
        if (this.ttl.size > 5000) this.ttl.clear();
        this.ttl.set(key, { value, until: Date.now() + TTL[method] });
      }
      return value;
    }).finally(() => this.inflight.delete(key));
    this.inflight.set(key, { p, wait, options });
    return p;
  }

  async read(method, params, opts) {
    if (opts.personal && this.routes && !this.pool.room(method)) {
      const routed = await this.routes.tryRead(method, params);
      if (routed) return routed;
    }
    return this.pool.call(method, params, opts);
  }

  transaction(params, opts) { return this.shared('getTransaction', params, opts); }

  // Share the SQLite probes, decompression and write too, even for a burst served entirely from disk.
  async readTransaction(params, opts) {
    const [sig, cfg] = params;
    const hit = this.cache.lookup(sig, cfg);
    if (hit) return { result: hit };
    const res = await this.read('getTransaction', params, opts);
    if (res.result) this.cache.store(sig, cfg, res.result);
    return res;
  }

  // Young bodies past the settle time: finalized ones go to disk, unknown ones are dropped at 90 s.
  async settleYoung() {
    if (this.settling) return;
    this.settling = true;
    try {
      const sigs = this.cache.dueYoung();
      for (let i = 0; i < sigs.length; i += STATUS_BATCH) {
        const chunk = sigs.slice(i, i + STATUS_BATCH);
        let res;
        try { res = await this.pool.call('getSignatureStatuses', [chunk, { searchTransactionHistory: true }], { priority: 'background' }); } catch { return; }   // busy: next round
        if (!Array.isArray(res.result?.value) || this.stopped) return;
        this.cache.settle(new Map(chunk.map((s, j) => [s, res.result.value[j] ?? null])));
      }
    } finally { this.settling = false; }
  }

  stop() { this.stopped = true; clearInterval(this.settler); }

  // A client's getSignaturesForAddress with `until`, cut here. On the public endpoint the same page took 4.5 s with
  // `until` and 60 to 103 ms without it (measured 2026-11-10). The answer is the same by definition: at most `limit`
  // rows from `before`, stopping early at `until`. Calls that differ only in `until` share one upstream request.
  async signaturesUntil(params, wait = {}) {
    const [address, opts] = Array.isArray(params) ? params : [];
    if (!opts || typeof opts !== 'object' || Array.isArray(opts) || params.length !== 2) return this.shared('getSignaturesForAddress', params, wait);
    const { until, ...rest } = opts;
    const res = await this.clientPage(address, rest, wait);
    if (until == null || !Array.isArray(res.result)) return res;
    const at = res.result.findIndex(r => r.signature === until);
    return at < 0 ? res : { result: res.result.slice(0, at) };
  }

  // Never reuse the head, an incomplete page, or one still changing confirmation status. The hub's repair
  // walks bypass this cache. Keep the uncut result so each visitor can use their own until cursor.
  async clientPage(address, opts, wait) {
    const method = 'getSignaturesForAddress', params = [address, opts];
    const { before, limit = SIG_PAGE, commitment = 'finalized' } = opts;
    if (typeof before !== 'string' || !before || !Number.isInteger(limit) || limit < 1 || limit > SIG_PAGE ||
        !['confirmed', 'finalized'].includes(commitment) || Object.keys(opts).some(k => !['before', 'limit', 'commitment'].includes(k))) {
      return this.shared(method, params, wait);
    }
    const key = requestKey(method, params), held = this.pages.get(key);
    if (held && held.until > this.now()) {
      this.sharing.pageHits++;
      return held.value;
    }
    const value = await this.shared(method, params, wait);
    const rows = value.result;
    if (!Array.isArray(rows) || rows.length !== limit || this.pages.get(key)?.value === value ||
        !rows.every(r => r?.confirmationStatus === 'finalized')) return value;
    const bytes = Buffer.byteLength(key) + Buffer.byteLength(JSON.stringify(rows));
    if (bytes > PAGE_BYTES) return value;
    const remove = k => { this.pageBytes -= this.pages.get(k).bytes; this.pages.delete(k); };
    if (this.pages.has(key)) remove(key);
    while (this.pages.size >= PAGE_MAX || this.pageBytes + bytes > PAGE_BYTES) remove(this.pages.keys().next().value);
    this.pages.set(key, { value, bytes, until: this.now() + PAGE_TTL_MS });
    this.pageBytes += bytes;
    return value;
  }

  async signatures(address, opts, callOpts) {
    const res = await this.shared('getSignaturesForAddress', [address, opts], callOpts);
    if (res.error) throw Object.assign(new Error(res.error.message), { rpc: res.error, handBack: res.handBack });
    return res.result || [];
  }

  // Newest first, stopping once `stop(row)` says the rest is out of range. Kept for a minute so pages stay cheap.
  async walk(address, floorTime, floorSlot) {
    const key = `${address}|${floorTime}|${floorSlot}`, held = this.walks.get(key);
    if (held && held.until > Date.now()) return held.rows;
    const rows = [];
    let before;
    for (let i = 0; ; i++) {
      if (i === WALK_PAGES) throw Object.assign(new Error('history too long to sort ascending'), { rpc: { code: -32602, message: `homerpc: over ${WALK_PAGES * SIG_PAGE} signatures; narrow filters.blockTime or use sortOrder desc` } });
      const page = await this.signatures(address, { limit: SIG_PAGE, ...(before ? { before } : {}) }, BULK);
      rows.push(...page);
      const last = page.at(-1);
      if (page.length < SIG_PAGE) break;
      if (floorTime !== null && last.blockTime < floorTime) break;
      if (floorSlot !== null && last.slot < floorSlot) break;
      before = last.signature;
    }
    if (this.walks.size > 200) this.walks.clear();
    this.walks.set(key, { rows, until: Date.now() + 60_000 });
    return rows;
  }

  // Helius getTransactionsForAddress from getSignaturesForAddress + getTransaction. Only tokenAccounts 'none' is possible.
  async transactionsForAddress([address, o = {}], wait = {}) {
    const full = (o.transactionDetails || 'signatures') === 'full';
    const limit = Math.min(o.limit || (full ? 100 : 1000), full ? 100 : 1000);
    const f = o.filters || {}, status = f.status || 'any', asc = o.sortOrder === 'asc';
    if (f.tokenAccounts && f.tokenAccounts !== 'none') return { error: { code: -32602, message: 'homerpc: filters.tokenAccounts needs an owner index, only "none" works here' } };
    const keep = r => inRange(r.slot, f.slot) && inRange(r.blockTime, f.blockTime) && (status === 'any' || (status === 'succeeded' ? !r.err : !!r.err));
    let rows, next = null;
    try {
      if (asc) {
        const list = (await this.walk(address, lowerBound(f.blockTime), lowerBound(f.slot))).filter(keep).reverse();
        const from = Number(/^a:(\d+)$/.exec(o.paginationToken || '')?.[1] || 0);
        rows = list.slice(from, from + limit);
        if (from + limit < list.length) next = `a:${from + limit}`;
      } else {
        rows = [];
        let before = /^d:(\w+)$/.exec(o.paginationToken || '')?.[1];
        const floorT = lowerBound(f.blockTime), floorS = lowerBound(f.slot);
        for (let i = 0; i < 20 && rows.length < limit; i++) {
          const page = await this.signatures(address, { limit: SIG_PAGE, ...(before ? { before } : {}) }, BULK);
          let done = page.length < SIG_PAGE;
          for (const r of page) {
            before = r.signature;
            if ((floorT !== null && r.blockTime < floorT) || (floorS !== null && r.slot < floorS)) { done = true; break; }
            if (keep(r)) rows.push(r);
            if (rows.length === limit) { next = `d:${r.signature}`; done = true; break; }
          }
          if (done) break;
          next = `d:${before}`;
        }
      }
    } catch (e) {
      if (e.rpc) return e.handBack ? { error: e.rpc, handBack: e.handBack } : { error: e.rpc };
      throw e;
    }
    const shape = r => ({ signature: r.signature, slot: r.slot, transactionIndex: r.transactionIndex ?? null, err: r.err, memo: r.memo ?? null, blockTime: r.blockTime, confirmationStatus: r.confirmationStatus });
    if (!full) return { result: { data: rows.map(shape), paginationToken: next } };
    const cfg = { encoding: o.encoding || 'json', maxSupportedTransactionVersion: o.maxSupportedTransactionVersion ?? 0, commitment: o.commitment === 'finalized' ? 'finalized' : 'confirmed' };
    // A failed page still leaves its rows in the cache, so the caller's retry only pays for what's missing.
    const data = new Array(rows.length).fill(null);
    if (this.dense && !wait.remote) await this.dense.fill(rows, cfg, this.cache, data);
    let at = 0, failure = null;
    const worker = async () => {
      while (at < rows.length && !failure) {
        const i = at++;
        if (data[i]) continue;
        try {
          const res = await this.transaction([rows[i].signature, cfg], BULK);
          if (res.error) failure = res.error;
          else if (res.result) data[i] = { ...res.result, transactionIndex: rows[i].transactionIndex ?? res.result.transactionIndex ?? null };
        } catch (e) { failure = { code: e.code || -32603, message: e.message }; }
      }
    };
    await Promise.all(Array.from({ length: BULK_WORKERS }, worker));
    if (failure) return { error: failure };
    return { result: { data: data.filter(Boolean), paginationToken: next } };
  }

  // Helius getPriorityFeeEstimate from the last 150 slots of getRecentPrioritizationFees (micro-lamports per CU).
  async priorityFee([p = {}] = [], wait = {}) {
    let res = await this.shared('getRecentPrioritizationFees', p.accountKeys?.length ? [p.accountKeys.slice(0, 128)] : [], wait);
    if (res.error) return res;
    if (!(res.result || []).some(x => x.prioritizationFee)) res = await this.shared('getRecentPrioritizationFees', [[FEE_REFERENCE]], wait);
    if (res.error) return res;
    const fees = (res.result || []).map(x => x.prioritizationFee).sort((a, b) => a - b);
    const levels = { min: fees[0] ?? 0, low: percentile(fees, 25), medium: percentile(fees, 50), high: percentile(fees, 75), veryHigh: percentile(fees, 95), unsafeMax: fees.at(-1) ?? 0 };
    const o = p.options || {};
    if (o.includeAllPriorityFeeLevels) return { result: { priorityFeeLevels: levels } };
    const name = String(o.priorityLevel || 'medium').toLowerCase();
    const pick = { min: 'min', low: 'low', medium: 'medium', high: 'high', veryhigh: 'veryHigh', unsafemax: 'unsafeMax', default: 'medium' }[name] || 'medium';
    return { result: { priorityFeeEstimate: levels[pick] } };
  }

  status() { return { denseHistory: this.dense?.stats ?? null, readRoutes: this.routes?.status() ?? [], accounts: this.accounts?.stats ?? null, calls: this.counts, sharing: this.sharing, cache: this.cache.status(), pool: { waiting: this.pool.waiting, busy: this.pool.busy }, upstreams: this.pool.status(), holders: this.holders.status() }; }
}
