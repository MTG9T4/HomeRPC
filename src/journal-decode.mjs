// The socket is the fast path. Keep the whole transaction unresolved if even one candidate is ambiguous.
import { base58 } from './holders.mjs';
import { CURVE, SWAP, TradeEvent, BuyEvent, SellEvent, CURVE_OTHER, SWAP_OTHER,
  CURVE_TRADES, SWAP_TRADES, CURVE_REST, SWAP_REST } from './journal-layouts.mjs';

const programs = new Set([CURVE, SWAP]);
const hex = b => b.subarray(0, 8).toString('hex');
const requireData = ok => { if (!ok) throw new Error('invalid layout'); };
function bytes64(s) {
  requireData(typeof s === 'string' && s.length <= 16384);
  const b = Buffer.from(s, 'base64');
  requireData(b.toString('base64') === s);
  return b;
}

export function poolMints(account) {
  if (account?.owner !== SWAP || account.executable || account.data?.[1] !== 'base64') return null;
  try {
    const b = bytes64(account.data[0]);
    if (b.length < 211 || hex(b) !== 'f19a6d0411b16dbc') return null;
    return { mint: base58(b.subarray(43, 75)), quoteMint: base58(b.subarray(75, 107)) };
  } catch { return null; }
}

function event(program, b) {
  const tag = hex(b), curve = program === CURVE;
  if ((curve ? CURVE_OTHER : SWAP_OTHER).has(tag)) return null;
  const layout = (curve ? [TradeEvent] : [BuyEvent, SellEvent]).find(x => x.tag === tag);
  requireData(layout);
  const v = {};
  let p = 8;
  for (const field of layout.fields) {
    const [key, kind] = field.split(':');
    if (kind === 'pubkey') { v[key] = base58(b.subarray(p, p + 32)); p += 32; }
    else if (kind === 'bool') { requireData(b[p] <= 1); v[key] = !!b[p++]; }
    else if (kind === 'u64') { v[key] = String(b.readBigUInt64LE(p)); p += 8; }
    else if (kind === 'i64') { v[key] = String(b.readBigInt64LE(p)); p += 8; }
    else if (kind === 'i128') p += 16;  // unused virtual reserve
    else if (kind === 'shareholders') p += 4 + 34 * b.readUInt32LE(p);
    else if (kind === 'string') {
      const n = b.readUInt32LE(p); p += 4;
      requireData(n <= 64);
      v[key] = b.toString('utf8', p, p + n); p += n;
    } else requireData(false);
    requireData(p <= b.length);
  }
  // Recorded PumpSwap buys and sells append one opaque 8-byte field after the pinned layout.
  requireData(p === b.length || (!curve && p + 8 === b.length));
  const buy = curve ? v.is_buy : layout === BuyEvent;
  const trade = { program, side: buy ? 'buy' : 'sell', user: v.user, timestamp: v.timestamp,
    baseAmount: curve ? v.token_amount : buy ? v.base_amount_out : v.base_amount_in,
    quoteAmount: curve ? v.quote_amount : buy ? v.quote_amount_in : v.quote_amount_out,
    creatorFee: v.creator_fee ?? v.coin_creator_fee };
  return curve ? { ...trade, mint: v.mint, quoteMint: v.quote_mint, solAmount: v.sol_amount, fee: v.fee,
    quoteTransferFee: v.quote_transfer_fee, block0Fee: v.block0_fee }
    : { ...trade, pool: v.pool, userQuoteAmount: buy ? v.user_quote_amount_in : v.user_quote_amount_out,
      protocolFee: v.protocol_fee, lpFee: v.lp_fee };
}

function fromLogs(logs) {
  if (!Array.isArray(logs) || !logs.length || logs.some(l => /^Log truncated/i.test(l))) return null;
  const stack = [], out = [];
  let invoked = false;
  for (const line of logs) {
    const start = /^Program (\w+) invoke \[(\d+)\]$/.exec(line);
    if (start) {
      if (+start[2] !== stack.length + 1) return null;
      stack.push({ program: start[1], events: [], expected: false });
      invoked = true;
      continue;
    }
    const top = stack.at(-1);
    const end = /^Program (\w+) (success|failed:.*)$/.exec(line);
    if (end) {
      if (!top || stack.pop().program !== end[1]) return null;
      if (end[2] === 'success') {
        if (top.expected && !top.events.some(e => e.program === top.program)) return null;
        (stack.at(-1)?.events ?? out).push(...top.events);
      }
      continue;
    }
    if (!top && line.startsWith('Program data: ')) return null;
    if (!programs.has(top?.program)) continue;
    if (/^Program log: Instruction: (Buy|Sell)/.test(line)) top.expected = true;
    if (line.startsWith('Program data: ')) {
      const e = event(top.program, bytes64(line.slice(14)));
      if (e) top.events.push(e);
    }
  }
  return stack.length || !invoked ? null : out;
}

// Anchor's event CPI contains its 8-byte prefix, then the same event as the program log.
// Accept a truncated transaction only when every trade instruction has a matching nested event.
function unbase58(s) {
  requireData(typeof s === 'string' && s.length <= 2400);
  let n = 0n;
  for (const ch of s) {
    const d = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.indexOf(ch);
    requireData(d >= 0);
    n = n * 58n + BigInt(d);
  }
  const h = n.toString(16);
  return Buffer.concat([Buffer.alloc(/^1*/.exec(s)[0].length), n ? Buffer.from(h.length % 2 ? '0' + h : h, 'hex') : Buffer.alloc(0)]);
}

function fromCpi(body) {
  const msg = body?.transaction?.message, meta = body?.meta;
  if (!msg?.instructions?.length || !Array.isArray(meta?.innerInstructions) || meta.err !== null) return null;
  const keys = [...msg.accountKeys, ...meta.loadedAddresses?.writable ?? [], ...meta.loadedAddresses?.readonly ?? []];
  const events = [];
  for (const [i, outer] of msg.instructions.entries()) {
    const stack = [];
    for (const ix of [{ ...outer, stackHeight: 1 }, ...meta.innerInstructions.find(g => g.index === i)?.instructions ?? []]) {
      const depth = ix.stackHeight, program = keys[ix.programIdIndex];
      requireData(program && Number.isInteger(depth) && depth >= 1 && depth <= stack.length + 1);
      stack.length = depth - 1;
      const parent = stack.at(-1), frame = { program };
      stack.push(frame);
      if (!programs.has(program)) continue;
      const data = unbase58(ix.data), tag = hex(data);
      if (tag === 'e445a52e51cb9a1d') {
        requireData(parent?.program === program);
        const e = event(program, data.subarray(8));
        if (e) {
          requireData(parent.trade && !parent.trade.event);
          parent.trade.event = e;
        }
      } else if ((program === CURVE ? CURVE_TRADES : SWAP_TRADES).has(tag)) {
        frame.trade = {};
        events.push(frame.trade);
      } else requireData((program === CURVE ? CURVE_REST : SWAP_REST).has(tag));
    }
  }
  return events.length && events.every(x => x.event) ? events.map(x => x.event) : null;
}

export function decodeTrades(mint, { logs, err }, pools = new Map(), body = null) {
  if (err != null) return { trades: [], failed: true };
  try {
    const all = fromLogs(logs) ?? fromCpi(body);
    if (!all) return { hole: 'incompleteLogs' };
    const missing = new Set(), trades = [];
    for (const [ordinal, raw] of all.entries()) {
      const info = raw.pool && pools.get(raw.pool);
      if (raw.pool && !info) { missing.add(raw.pool); continue; }
      const trade = { ...raw, ...info, ordinal };
      if (trade.mint === mint) trades.push(trade);
    }
    return missing.size ? { hole: 'pool', pools: [...missing] } : { trades };
  } catch { return { hole: 'unknownLayout' }; }
}
