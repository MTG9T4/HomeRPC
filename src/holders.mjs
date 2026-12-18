// Holder lists from one getProgramAccounts snapshot per mint. getTokenLargestAccounts answered 429 on the public
// endpoint every time; getProgramAccounts with a mint filter did not (measured 2026-11-10: 8 to 586,534 accounts,
// 98 ms to 15.8 s, and the amounts summed to exactly the supply every time). No dataSize filter: Token-2022 accounts
// vary in size and one lost most of them.
import { BusyError, sizeText } from './pool.mjs';

export const TOKEN = 'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA';
export const TOKEN_2022 = 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb';
const MB = 2 ** 20;
// The public endpoint allows 100 MB per 30 s per IP; holder fetches keep to 60 so the rest of homerpc has room.
export const HOLDER_DEFAULTS = {
  maxBytes: 32 * MB, budgetBytes: 60 * MB, budgetWindowMs: 30_000, bytesPerSec: 250_000,
  minReuseMs: 10_000, maxReuseMs: 15 * 60_000, waitMs: 20_000, tooLargeMs: 3_600_000, staleFactor: 4,
};
const TOP = 20, PAGE_MAX = 1000;
// Inside the 97-byte slice that starts at the account's byte 32.
const OWNER = 0, AMOUNT = 32, STATE = 76, DELEGATED = 89, SLICE = 97;
const sleep = ms => new Promise(r => setTimeout(r, ms));

const ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
export function base58(bytes) {
  const digits = [];
  for (const byte of bytes) {
    let carry = byte;
    for (let i = 0; i < digits.length; i++) { carry += digits[i] << 8; digits[i] = carry % 58; carry = (carry / 58) | 0; }
    while (carry) { digits.push(carry % 58); carry = (carry / 58) | 0; }
  }
  let out = '';
  for (const byte of bytes) { if (byte) break; out += '1'; }
  for (let i = digits.length - 1; i >= 0; i--) out += ALPHABET[digits[i]];
  return out;
}

const isAddress = v => typeof v === 'string' && /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(v);

// Exact decimal string from a raw amount, no float math: 1500000 with 6 decimals is "1.5".
export function uiString(amount, decimals) {
  if (!decimals) return amount.toString();
  const s = amount.toString().padStart(decimals + 1, '0');
  const whole = s.slice(0, -decimals), frac = s.slice(-decimals).replace(/0+$/, '');
  return frac ? `${whole}.${frac}` : whole;
}

export const reuseMs = (bytes, o = HOLDER_DEFAULTS) => Math.min(o.maxReuseMs, Math.max(o.minReuseMs, Math.round(bytes / o.bytesPerSec * 1000)));

// A u64 as a JSON number, exact past 2^53, like the number Helius sends.
const rawNumber = n => JSON.rawJSON(n.toString());

// A failure inside homerpc (too large, could not start, upstream down): a tunnel caller is handed back to its fallback.
const handBack = message => Object.assign(new Error(message), { rpc: { code: -32000, message }, handBack: true });
const invalid = message => Object.assign(new Error(message), { rpc: { code: -32602, message } });

export class Holders {
  constructor({ pool, ...options } = {}) {
    this.pool = pool;
    this.o = { ...HOLDER_DEFAULTS, ...options };
    this.mints = new Map();       // mint -> { program, decimals }, for the life of the process
    this.mintWait = new Map();
    this.snaps = new Map();       // mint -> latest snapshot
    this.inflight = new Map();    // mint -> the fetch callers share
    this.sizes = new Map();       // mint -> bytes of its last answer, the estimate for the next one
    this.tooLarge = new Map();    // mint -> until
    this.window = [];             // { at, bytes } of recent fetches, for the byte budget
    this.running = false;         // one holder fetch at a time across all mints
    this.stats = { fetches: 0, failures: 0, bytes: 0, staleServed: 0 };
    this.lastError = null;
  }

  async mint(mint, deadline) {
    const held = this.mints.get(mint);
    if (held) return held;
    if (!this.mintWait.has(mint)) this.mintWait.set(mint, this.readMint(mint, deadline).finally(() => this.mintWait.delete(mint)));
    return this.mintWait.get(mint);
  }

  async readMint(mint, deadline) {
    let res;
    try { res = await this.pool.call('getAccountInfo', [mint, { encoding: 'base64' }], { maxWaitMs: Math.max(1, deadline - Date.now()) }); } catch (e) {
      if (e instanceof BusyError) throw handBack(`homerpc: holder list for ${mint} could not start within ${this.o.waitMs / 1000} s`);
      throw e;
    }
    if (res.error) throw handBack(`homerpc: reading mint ${mint} failed upstream (${res.error.code ?? ''} ${String(res.error.message || '').slice(0, 120)})`);
    const v = res.result?.value;
    const data = typeof v?.data?.[0] === 'string' ? Buffer.from(v.data[0], 'base64') : null;
    // A token account has the same owner program; its size tells it apart (82 bytes for a mint, or a Token-2022 mint
    // with extensions: past 165 bytes with account type 1).
    const shaped = data && data[45] === 1 && (data.length === 82 || (v.owner === TOKEN_2022 && data.length > 165 && data[165] === 1));
    if (!v || ![TOKEN, TOKEN_2022].includes(v.owner) || !shaped) throw invalid(`homerpc: ${mint} is not a token mint`);
    const info = { program: v.owner, decimals: data[44] };
    this.mints.set(mint, info);
    return info;
  }

  acquire(need) {
    const now = Date.now();
    this.window = this.window.filter(x => now - x.at < this.o.budgetWindowMs);
    if (this.running || this.window.reduce((n, x) => n + x.bytes, 0) + need > this.o.budgetBytes) return false;
    this.running = true;
    return true;
  }

  release(bytes) {
    this.running = false;
    if (bytes) this.window.push({ at: Date.now(), bytes });
  }

  // Waits for the one holder slot and for room in the byte budget. A mint never seen counts as maxBytes.
  async slot(estimate, deadline, mint) {
    const need = Math.min(estimate, this.o.budgetBytes);
    for (;;) {
      const now = Date.now();
      if (this.acquire(need)) return;
      if (now >= deadline) throw handBack(`homerpc: holder list for ${mint} could not start within ${this.o.waitMs / 1000} s`);
      await sleep(25);
    }
  }

  async fetch(mint) {
    const deadline = Date.now() + this.o.waitMs;
    const info = await this.mint(mint, deadline);
    await this.slot(this.strictBudget ? this.o.maxBytes : this.sizes.get(mint) ?? this.o.maxBytes, deadline, mint);
    let res;
    try {
      res = await this.pool.call('getProgramAccounts', [info.program, { encoding: 'base64', commitment: 'confirmed', withContext: true, dataSlice: { offset: 32, length: SLICE }, filters: [{ memcmp: { offset: 0, bytes: mint } }] }], { maxWaitMs: Math.max(1, deadline - Date.now()), maxBytes: this.o.maxBytes, ...(this.strictBudget ? { singleAttempt: true } : {}) });
    } catch (e) {
      if (e instanceof BusyError) throw handBack(`homerpc: holder list for ${mint} could not start within ${this.o.waitMs / 1000} s`);
      throw e;
    } finally {
      this.release(this.strictBudget && (!res || res.error) && !res?.tooLarge ? this.o.maxBytes : 0);
    }
    this.stats.fetches++;
    if (res.tooLarge) {
      this.window.push({ at: Date.now(), bytes: this.o.maxBytes });
      this.stats.bytes += this.o.maxBytes;
      this.tooLarge.set(mint, Date.now() + this.o.tooLargeMs);
      throw Object.assign(handBack(`homerpc: holder list for ${mint} is over ${sizeText(this.o.maxBytes)}, too large to serve here`), { stale: false });
    }
    if (res.error) throw handBack(`homerpc: holder list for ${mint} failed upstream (${res.error.code ?? ''} ${String(res.error.message || '').slice(0, 120)})`);
    this.window.push({ at: Date.now(), bytes: res.bytes });
    this.stats.bytes += res.bytes;
    this.sizes.set(mint, res.bytes);
    const rows = [];
    for (const a of res.result?.value || []) {
      const b = Buffer.from(a.account?.data?.[0] || '', 'base64');
      if (b.length < SLICE) continue;
      rows.push({ address: a.pubkey, ownerBytes: b.subarray(OWNER, OWNER + 32), amount: b.readBigUInt64LE(AMOUNT), delegated: b.readBigUInt64LE(DELEGATED), frozen: b[STATE] === 2 });
    }
    const snap = { mint, ...info, slot: res.result?.context?.slot ?? null, rows, bytes: res.bytes, at: Date.now(), reuse: reuseMs(res.bytes, this.o) };
    this.snaps.set(mint, snap);
    return snap;
  }

  // The snapshot to answer from: a fresh one, the one in flight, or after a failed fetch one under staleFactor times
  // its reuse time.
  async snapshot(mint) {
    if ((this.tooLarge.get(mint) || 0) > Date.now()) throw handBack(`homerpc: holder list for ${mint} is over ${sizeText(this.o.maxBytes)}, too large to serve here`);
    const held = this.snaps.get(mint);
    if (held && Date.now() - held.at < held.reuse) return held;
    if (!this.inflight.has(mint)) this.inflight.set(mint, this.fetch(mint).finally(() => this.inflight.delete(mint)));
    try { return await this.inflight.get(mint); } catch (e) {
      const stale = this.snaps.get(mint);
      if (e.handBack && e.stale !== false && stale && Date.now() - stale.at < this.o.staleFactor * stale.reuse) { this.stats.staleServed++; return stale; }
      throw e;
    }
  }

  // { result } | { error, handBack? }
  async answer(f) {
    try { return { result: await f() }; } catch (e) {
      if (!e.rpc) throw e;
      if (e.handBack) { this.stats.failures++; this.lastError = `${new Date().toISOString().slice(11, 19)} ${e.message}`; }
      return e.handBack ? { error: e.rpc, handBack: 'holders' } : { error: e.rpc };
    }
  }

  // Standard getTokenLargestAccounts: the 20 largest, ties by address; zero balances only to fill up to 20.
  largest(params = []) {
    return this.answer(async () => {
      const [mint] = Array.isArray(params) ? params : [];
      if (!isAddress(mint)) throw invalid('homerpc: getTokenLargestAccounts needs a mint address');
      const snap = await this.snapshot(mint);
      if (!snap.largest) {
        const byAmount = (a, b) => (a.amount === b.amount ? (a.address < b.address ? -1 : 1) : a.amount > b.amount ? -1 : 1);
        const held = snap.rows.filter(r => r.amount > 0n).sort(byAmount).slice(0, TOP);
        if (held.length < TOP) held.push(...snap.rows.filter(r => r.amount === 0n).sort(byAmount).slice(0, TOP - held.length));
        snap.largest = held;
      }
      return {
        context: { slot: snap.slot },
        value: snap.largest.map(r => {
          const s = uiString(r.amount, snap.decimals);
          return { address: r.address, amount: r.amount.toString(), decimals: snap.decimals, uiAmount: Number(s), uiAmountString: s };
        }),
      };
    });
  }

  // Helius getTokenAccounts for a mint: sorted by address, paged by `page` or by `cursor`.
  tokenAccounts(params) {
    return this.answer(async () => {
      const p = (Array.isArray(params) ? params[0] : params) || {};
      if (!isAddress(p.mint)) throw invalid('homerpc: getTokenAccounts needs a mint address');
      if (p.owner !== undefined && !isAddress(p.owner)) throw invalid('homerpc: owner must be an address');
      const limit = p.limit === undefined ? PAGE_MAX : p.limit;
      if (!Number.isInteger(limit) || limit < 1) throw invalid('homerpc: limit must be a positive whole number');
      if (p.page !== undefined && (!Number.isInteger(p.page) || p.page < 1)) throw invalid('homerpc: page must be a whole number from 1');
      if (p.page !== undefined && p.cursor !== undefined) throw invalid('homerpc: use page or cursor, not both');
      const n = Math.min(limit, PAGE_MAX);
      const snap = await this.snapshot(p.mint);
      if (!snap.byAddress) snap.byAddress = [...snap.rows].sort((a, b) => (a.address < b.address ? -1 : a.address > b.address ? 1 : 0));
      const ownerOf = r => (r.owner ??= base58(r.ownerBytes));
      let list = snap.byAddress;
      if (!p.options?.showZeroBalance) list = snap.nonzero ??= list.filter(r => r.amount > 0n);
      if (p.owner) list = list.filter(r => ownerOf(r) === p.owner);
      let from = 0;
      if (p.cursor !== undefined) {
        const cursor = String(p.cursor);
        let end = list.length;
        while (from < end) {
          const mid = Math.floor((from + end) / 2);
          if (list[mid].address <= cursor) from = mid + 1;
          else end = mid;
        }
      } else if (p.page) from = (p.page - 1) * n;
      const rows = list.slice(from, from + n);
      return {
        last_indexed_slot: snap.slot, total: rows.length, limit: n,
        ...(from + n < list.length ? { cursor: rows.at(-1).address } : {}),
        token_accounts: rows.map(r => ({ address: r.address, mint: p.mint, owner: ownerOf(r), amount: rawNumber(r.amount), delegated_amount: rawNumber(r.delegated), frozen: r.frozen })),
      };
    });
  }

  status() {
    const now = Date.now();
    return { mints: this.snaps.size, ...this.stats, tooLarge: [...this.tooLarge].filter(([, t]) => t > now).map(([m]) => m), lastError: this.lastError };
  }
}
