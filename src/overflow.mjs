// Optional local-client reads only. Never add a lane to Pool, broadcasts, journal scans or subscription repairs.
export const MAINNET = '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d';
export const SAMPLE = '2j8Fzim6MxsdntC3qoHfwKdGLN7Xy2uJdc4hbeCcHx9daLmodmKTY6RYpQKvATa25j8FyPAHTtnstq62R8p8Pk9s';
export const SLOT = 482794448;
const final = { commitment: 'finalized' };
const tx = { ...final, encoding: 'json', maxSupportedTransactionVersion: 0 };
const methods = new Set(['getSlot', 'getBalance', 'getTransaction']);
const slot = n => Number.isSafeInteger(n) && n > 0;
const balance = b => slot(b?.context?.slot) && Number.isFinite(b.value) && b.value >= 0;
const solanaHost = h => /^api\.mainnet(-beta)?\.solana\.com$/.test(h);

export function presets(list = [], primary = [], port) {
  const fail = () => { throw Error('upstreams.json: invalid or duplicate overflow preset or endpoint'); };
  if (!Array.isArray(list) || list.length > 2) fail();
  const seen = new Set();
  return list.map(entry => {
    const name = entry?.preset;
    if (seen.has(name) || !['solana-dev', 'local-node'].includes(name)) fail();
    seen.add(name);
    const dev = name === 'solana-dev';
    if (Object.keys(entry).some(k => k !== 'preset' && (dev || k !== 'port'))) fail();
    if (!dev && (!Number.isInteger(entry.port) || entry.port < 1 || entry.port > 65535 || entry.port === port)) fail();
    const url = dev ? 'https://api.mainnet.solana.com' : 'http://127.0.0.1:' + entry.port;
    if (primary.some(u => {
      const dest = new URL(u.url);
      return dev ? solanaHost(dest.hostname) : ['127.0.0.1', 'localhost'].includes(dest.hostname) && Number(dest.port || 80) === entry.port;
    })) fail();
    return { name, url };
  });
}

export class Overflow {
  constructor(entries, { fetcher = fetch, now = Date.now, pause = ms => new Promise(r => setTimeout(r, ms)) } = {}) {
    Object.assign(this, { fetcher, now, pause });
    this.lanes = entries.map(({ name, url }) => ({ url, next: 0, stats: { name, state: 'checking', probes: 0, sent: 0, served: 0, failed: 0 } }));
    this.abort = new AbortController();
  }
  supports(method) { return methods.has(method) && this.lanes.some(l => l.stats.state === 'ready'); }
  status() { return this.lanes.map(l => ({ ...l.stats })); }
  stop() { this.abort.abort(); }

  async read(l, method, params) {
    const signal = AbortSignal.any([this.abort.signal, AbortSignal.timeout(3500)]);
    l.next = this.now() + 1100;
    const response = await this.fetcher(l.url, { method: 'POST', redirect: 'error', signal,
      headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
    for (const h of ['x-ratelimit-method-limit', 'x-ratelimit-method-remaining', 'x-ratelimit-remaining', 'x-ratelimit-connrate-remaining']) {
      const v = response.headers.get(h);
      if (v !== null && !(Number(v) > 0)) { await response.body?.cancel(); throw Error(); }
    }
    if (!response.ok) { await response.body?.cancel(); throw Error(); }
    const chunks = [];
    let size = 0;
    for await (const chunk of response.body) {
      if ((size += chunk.length) > 4 * 2 ** 20) throw Error();
      chunks.push(chunk);
    }
    const b = JSON.parse(Buffer.concat(chunks).toString());
    if (b?.id !== 1 || b.jsonrpc !== '2.0' || b.error || !Object.hasOwn(b, 'result')) throw Error();
    return b.result;
  }

  async qualify(pool) {
    if (!this.lanes.length) return;
    const reference = async method => (await pool.call(method, method === 'getSlot' ? [final] : [], { maxWaitMs: 1000 })).result;
    for (const l of this.lanes) {
      const probe = async (method, params) => {
        await this.pause(Math.max(0, l.next - this.now()));
        this.abort.signal.throwIfAborted();
        l.stats.probes++;
        return this.read(l, method, params);
      };
      try {
        if (await reference('getGenesisHash') !== MAINNET || await probe('getGenesisHash', []) !== MAINNET) throw Error();
        const tip = await probe('getSlot', [final]), trusted = await reference('getSlot');
        if (!slot(tip) || !slot(trusted) || Math.abs(tip - trusted) > 32) throw Error();
        const b = await probe('getBalance', ['SysvarRent111111111111111111111111111111111', final]);
        if (!balance(b) || !b.value || Math.abs(b.context.slot - tip) > 32) throw Error();
        const old = await probe('getTransaction', [SAMPLE, tx]);
        if (old?.slot !== SLOT || old.transaction?.signatures?.[0] !== SAMPLE || old.meta?.err !== null) throw Error();
        if (await probe('getTransaction', ['1'.repeat(64), tx]) !== null) throw Error();
        l.stats.state = 'ready';
      } catch { l.stats.state = 'rejected'; }
    }
  }

  async tryRead({ method, params = [], id = null }) {
    if (!methods.has(method) || !Array.isArray(params)) return;
    for (const l of this.lanes) {
      if (l.stats.state !== 'ready' || l.active || l.next > this.now()) continue;
      l.active = true;
      l.stats.sent++;
      try {
        const result = await this.read(l, method, params);
        if (method === 'getTransaction' && result?.transaction?.signatures && result.transaction.signatures[0] !== params[0])
          throw Error();
        if (result === null && method === 'getTransaction') continue; // a short archive cannot establish absence
        if (method === 'getSlot' ? !slot(result) : method === 'getBalance' ? !balance(result) : !slot(result?.slot) || !result.transaction)
          throw Error();
        l.stats.served++;
        return { jsonrpc: '2.0', result, id };
      } catch {
        l.stats.failed++;
        l.stats.state = 'rejected';
      } finally { l.active = false; }
    }
  }
}
