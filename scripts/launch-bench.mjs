// Offline comparison. No listeners, outbound requests, files or live data.
import { TxCache } from '../src/cache.mjs';
import { Gateway } from '../src/gateway.mjs';
import { Hub } from '../src/hub.mjs';
import { Pool } from '../src/pool.mjs';
import { TRACK_CFG } from '../src/tracker.mjs';

const cfgs = [TRACK_CFG, { maxSupportedTransactionVersion: 1, commitment: 'confirmed' },
  { commitment: 'confirmed', maxSupportedTransactionVersion: 1 }];
const body = sig => ({ slot: 1, version: 0, blockTime: 1, transaction: { signatures: [sig] },
  meta: { err: null, logMessages: Array.from({ length: 50 }, (_, i) => 'Program log ' + i + ' ' + sig.repeat(24)) } });
const visitors = Array.from({ length: 300 }, (_, i) => ['trade' + (i % 6), cfgs[Math.floor(i / 6) % 3]]);

async function burst(limited) {
  const cache = new TxCache(':memory:');
  const pool = new Pool([{ name: 'fixture', rps: 40, burst: 40, windowSecs: 10, methodMax: limited ? 10 : 40,
    totalMax: 40, history: true }], { maxWaitMs: 0, now: () => 1 });
  let sends = 0, reads = 0;
  const upstream = pool.upstreams[0], read = cache.readDisk.bind(cache);
  cache.readDisk = key => { reads++; return read(key); };
  upstream.send = async (_, [sig]) => { sends++; return { status: 200, body: { result: body(sig) } }; };
  const g = new Gateway({ pool, cache });
  try {
    for (const stage of limited ? ['limited'] : ['cold', 'warm']) {
      sends = reads = 0;
      const puts = cache.puts, t = performance.now();
      const out = await Promise.allSettled(visitors.map(p => g.rpc('getTransaction', p)));
      const answered = out.filter((r, i) => r.value?.result?.transaction.signatures[0] === visitors[i][0]).length;
      const busy = out.filter(r => r.reason?.code === -32429).length;
      console.log({ stage, answered, busy, sends, reads, writes: cache.puts - puts, ms: +(performance.now() - t).toFixed(2) });
    }
  } finally { g.stop(); pool.stop(); cache.close(); }
}

async function pages() {
  let sends = 0, correct = 0;
  const rows = Array.from({ length: 100 }, (_, i) => ({ signature: 's' + i, confirmationStatus: 'finalized', slot: 100 - i }));
  const pool = { call: async () => { sends++; return { result: rows }; } };
  const g = new Gateway({ pool });
  try {
    for (let i = 0; i < 30; i++) {
      const r = await g.rpc('getSignaturesForAddress', ['coin', { before: 'cursor', until: 's' + i, limit: 100, commitment: 'confirmed' }]);
      if (r.result.length === i) correct++;
    }
    console.log({ stage: 'older page', sends, correct });
  } finally { g.stop(); }
}

async function gap(baseline = false) {
  const rows = Array.from({ length: 12001 }, (_, i) => ({ signature: 's' + i, slot: 12001 - i, blockTime: 1 }));
  const seen = new Map(rows.map(r => [r.signature, true])), delivered = [];
  for (const i of baseline ? [2, 999, 1197, 1200] : [2, 6000, 11997]) seen.delete('s' + i);
  let sends = 0;
  const gateway = {
    signatures: async (_, { before, limit }) => {
      sends++;
      const start = before ? Number(before.slice(1)) + 1 : 0;
      return rows.slice(start, start + limit);
    },
    transaction: async ([sig]) => ({ result: body(sig) }),
  };
  const hub = new Hub({ url: 'ws://127.0.0.1:9', gateway });
  const s = { method: 'logsSubscribe', mention: 'coin', baselined: true, sweptTo: 's12000', sweptSlot: 1,
    seen, queued: new Set(), backlog: [], pending: new Map(), clients: new Map([[1, { send: m => delivered.push(m.params.result.value.signature) }]]) };
  if (baseline) Object.assign(s, { baselined: false, ackSlot: rows[1199].slot });
  try {
    for (let i = 0; i < 3; i++) await hub.repair(s);
    console.log({ stage: baseline ? 'late baseline' : 'three repairs', sends, delivered, truncated: hub.repairTruncated, failures: hub.repairFailures || 0 });
  } finally { hub.stop(); }
}

await burst(false);
await burst(true);
await pages();
await gap();
await gap(true);
