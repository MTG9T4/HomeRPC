import { DatabaseSync } from 'node:sqlite';
import { setTimeout as pause } from 'node:timers/promises';
import { MAINNET, SAMPLE, SLOT } from './overflow.mjs';

const methods = new Set(['getSlot', 'getBalance', 'getTransaction']);
const month = now => new Date(now).toISOString().slice(0, 7);
const positive = n => Number.isSafeInteger(n) && n > 0;
const final = { commitment: 'finalized' };
const family = host => {
  host = host.replace(/\.$/, '');
  return ['alchemy.com', 'quiknode.pro', 'chainstack.com'].find(d => host === d || host.endsWith('.' + d));
};

// Deliberately closed host families. No custom account names, CNAMEs, alternate ports or redirects.
export function readRoutes(cfg) {
  try {
    const routes = cfg.readRoutes === undefined ? [] : cfg.readRoutes;
    if (!Array.isArray(routes)) throw Error();
    const seen = new Set([...(cfg.http ?? []).map(h => h.url), ...(cfg.ws ?? []), cfg.fallback?.url]
      .filter(Boolean).map(url => family(new URL(url).hostname)));
    return routes.map(r => {
      const { url, period, credits, rps, history, costs } = r;
      const u = new URL(url), name = family(u.hostname);
      if (!name || seen.has(name) || u.protocol !== 'https:' || u.port || u.hash || u.username || u.password ||
          typeof url !== 'string' || typeof period !== 'string' || !/^\d{4}-(0[1-9]|1[0-2])$/.test(period) ||
          !positive(credits) || !positive(rps) || rps > 1000 || typeof history !== 'boolean' ||
          Object.keys(r).some(k => !['url', 'period', 'credits', 'rps', 'history', 'costs'].includes(k)) ||
          !positive(costs.getGenesisHash) || !positive(costs.getSlot) ||
          Object.entries(costs).some(([m,c]) => (!methods.has(m) && m !== 'getGenesisHash') || !positive(c)) ||
          (costs.getTransaction && !history)) throw Error();
      seen.add(name);
      const sensitive = [url, u.href, ...u.searchParams.values(), ...u.pathname.split('/').map(decodeURIComponent),
        ...u.hostname.slice(0, -name.length).split('.')].filter(x => x.length >= 4)
        .flatMap(v => [JSON.stringify(v).slice(1, -1), encodeURIComponent(v)]);
      return { name, url, period, credits, rps, history, costs, sensitive };
    });
  } catch { throw Error('upstreams.json: invalid or duplicate readRoutes provider, period, limits or method costs'); }
}

export class ReadRoutes {
  constructor(entries, file, { now = Date.now, fetcher = fetch, sleep = pause } = {}) {
    Object.assign(this, { now, fetcher, sleep });
    this.controller = new AbortController();
    this.routes = entries.map(entry => ({ ...entry, state: 'checking', sent: 0, served: 0, failures: 0, latency: 100 }));
    this.db = new DatabaseSync(file);
    this.db.exec(`PRAGMA synchronous=FULL;
      CREATE TABLE IF NOT EXISTS credits(provider TEXT, period TEXT, used INTEGER NOT NULL CHECK(used>=0),
        PRIMARY KEY(provider,period));
      CREATE TABLE IF NOT EXISTS cooldown(provider TEXT PRIMARY KEY, untilMs INTEGER NOT NULL);`);
    this.read = this.db.prepare('SELECT used FROM credits WHERE provider=? AND period=?');
    this.next = this.db.prepare('SELECT untilMs FROM cooldown WHERE provider=?');
    this.charge = this.db.prepare(`INSERT INTO credits VALUES(?,?,?)
      ON CONFLICT(provider,period) DO UPDATE SET used=used+excluded.used`);
    this.cool = this.db.prepare(`INSERT INTO cooldown VALUES(?,?) ON CONFLICT(provider)
      DO UPDATE SET untilMs=max(untilMs,excluded.untilMs)`);
  }

  budget(r) {
    const used = this.read.get(r.name, r.period)?.used ?? 0;
    return { remaining: r.period === month(this.now()) ? Math.max(0, r.credits - used) : 0,
      next: this.next.get(r.name)?.untilMs ?? 0 };
  }

  reserve(r, method) {
    // Recheck under the write lock. Commit even failed attempts before touching the network.
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const { remaining, next } = this.budget(r), cost = r.costs[method];
      if (!positive(cost) || cost > remaining || next > this.now()) return false;
      this.charge.run(r.name, r.period, cost);
      this.cool.run(r.name, this.now() + Math.ceil(1000 / r.rps) + 1);
      this.db.exec('COMMIT');
      return true;
    } finally { if (this.db.isTransaction) this.db.exec('ROLLBACK'); }
  }

  async request(r, method, params) {
    if (r.active || !this.reserve(r, method)) return;
    r.active = true;
    r.sent++;
    const start = this.now();
    try {
      const response = await this.fetcher(r.url, { method: 'POST', redirect: 'error',
        signal: AbortSignal.any([this.controller.signal, AbortSignal.timeout(5000)]),
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
      const retry = response.headers.get('retry-after');
      if (retry || response.status === 429) {
        const until = /^\d+(\.\d+)?$/.test(retry) ? this.now() + Math.ceil(Number(retry) * 1000) : Date.parse(retry);
        this.cool.run(r.name, Number.isFinite(until) && until > this.now() ? Math.min(until, Number.MAX_SAFE_INTEGER) : this.now() + 10000);
      }
      if (!response.ok) { await response.body?.cancel(); throw Error(); }
      const chunks = [];
      let bytes = 0;
      for await (const chunk of response.body) {
        if ((bytes += chunk.length) > 4 * 2 ** 20) throw Error();
        chunks.push(chunk);
      }
      const b = JSON.parse(Buffer.concat(chunks).toString());
      if (b?.id !== 1 || b.jsonrpc !== '2.0' || b.error || !Object.hasOwn(b, 'result')) throw Error();
      const text = JSON.stringify(b.result);
      if (r.sensitive.some(v => text.includes(v))) throw Error();
      r.latency = Math.round(.75 * r.latency + .25 * Math.max(1, this.now() - start));
      return b.result;
    } catch {
      r.failures++;
      if (!this.controller.signal.aborted) {
        try { this.cool.run(r.name, this.now() + 1000); } catch { r.state = 'disabled'; }
      }
    } finally { r.active = false; }
  }

  async qualify(pool) {
    const reference = async method => (await pool.call(method, method === 'getSlot' ? [final] : [], { maxWaitMs: 1000 })).result;
    for (const r of this.routes) {
      const probe = async (method, params) => {
        const wait = this.budget(r).next - this.now();
        if (wait > 5000) throw Error();
        if (wait > 0) await this.sleep(wait, undefined, { signal: this.controller.signal });
        this.controller.signal.throwIfAborted();
        return this.request(r, method, params);
      };
      try {
        if (this.budget(r).remaining === 0 || await reference('getGenesisHash') !== MAINNET ||
            await probe('getGenesisHash', []) !== MAINNET) throw Error();
        const tip = await probe('getSlot', [final]), base = await reference('getSlot');
        if (!positive(tip) || !positive(base) || Math.abs(tip - base) > 32) throw Error();
        if (r.costs.getTransaction) {
          const tx = await probe('getTransaction', [SAMPLE, { ...final, encoding: 'json', maxSupportedTransactionVersion: 0 }]);
          if (tx?.slot !== SLOT || tx.transaction?.signatures?.[0] !== SAMPLE || tx.meta?.err !== null) throw Error();
        }
        r.state = 'ready';
      } catch { r.state = 'disabled'; }
    }
  }

  supports(method) { return methods.has(method) && this.routes.some(r => r.costs[method]); }

  valid(method, params, result) {
    if (method === 'getSlot') return positive(result) && result >= (params[0]?.minContextSlot ?? 0);
    if (method === 'getBalance') return positive(result?.context?.slot) &&
      result.context.slot >= (params[1]?.minContextSlot ?? 0) && Number.isFinite(result.value) && result.value >= 0;
    const v = result?.version;
    return positive(result?.slot) && Array.isArray(result.transaction?.signatures) &&
      result.transaction.signatures[0] === params[0] && Object.hasOwn(result, 'meta') &&
      (v === undefined || v === 'legacy' || (Number.isSafeInteger(v) && v >= 0 &&
        v <= (params[1]?.maxSupportedTransactionVersion ?? -1)));
  }

  async tryRead(method, params) {
    if (!methods.has(method) || !Array.isArray(params) || this.controller.signal.aborted) return;
    if (method === 'getTransaction' && (typeof params[0] !== 'string' ||
        (params[1]?.encoding ?? 'json') !== 'json' || typeof params[1] === 'string')) return;
    const choices = [];
    for (const r of this.routes) {
      if (r.state !== 'ready' || r.active || !r.costs[method] || (method === 'getTransaction' && !r.history)) continue;
      const { remaining, next } = this.budget(r);
      if (remaining < r.costs[method] || next > this.now()) continue;
      const score = r.latency + 100 * (1 - remaining / r.credits) + (r.history && method !== 'getTransaction' ? 100 : 0);
      choices.push({ r, score });
    }
    for (const { r } of choices.sort((a,b) => a.score - b.score)) {
      const result = await this.request(r, method, params);
      if (!this.valid(method, params, result)) continue;
      r.served++;
      return { result };
    }
  }

  status() {
    return this.routes.map(r => ({ name: r.name, state: r.state, period: r.period, ...this.budget(r),
      history: r.history, latencyMs: r.latency, attempts: r.sent, served: r.served, failures: r.failures }));
  }

  stop() { this.controller.abort(); this.db.close(); }
}
