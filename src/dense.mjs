// Only the current address-history response owns these derived bodies. Never seed TxCache.
const MIN_MISSES = 32;
const MiB = 2 ** 20;
export class DenseHistory {
  constructor(holders) {
    this.holders = holders;
    holders.strictBudget = true;
    this.stats = { attempts: 0, used: 0, bodies: 0, bytesCharged: 0, skipped: 0 };
  }

  async fill(rows, cfg, cache, data) {
    if (cfg.commitment !== 'finalized' || cfg.encoding !== 'json' ||
        ![0, 1].includes(cfg.maxSupportedTransactionVersion) || rows.length < MIN_MISSES) return;
    const slots = new Map();
    for (const [i, row] of rows.entries()) {
      if (row.confirmationStatus !== 'finalized' || !Number.isSafeInteger(row.slot) || row.slot < 0 ||
          typeof row.signature !== 'string' || !row.signature || row.err === undefined) continue;
      if (!slots.has(row.slot)) slots.set(row.slot, new Map());
      slots.get(row.slot).set(row.signature, i);
    }
    for (const [slot, wants] of slots) {
      if (wants.size < MIN_MISSES) continue;
      for (const sig of wants.keys()) if (cache.peek(sig, cfg)) wants.delete(sig);
      if (wants.size < MIN_MISSES) continue;
      // At least 32 misses for 4 MiB, scaling up to 8 MiB. Never queue behind a scan.
      const limit = Math.min(8 * MiB, wants.size * 128 * 1024);
      const block = await this.fetch(slot, cfg, limit);
      if (!Array.isArray(block?.transactions) || !Number.isSafeInteger(block.blockTime)) continue;
      const found = new Map();
      for (const [index, tx] of block.transactions.entries()) {
        const sig = tx?.transaction?.signatures?.[0];
        if (!wants.has(sig)) continue;
        const row = rows[wants.get(sig)];
        if (found.has(sig) || !Array.isArray(tx.transaction.signatures) || !Array.isArray(tx.transaction.message?.accountKeys) ||
            !Array.isArray(tx.meta?.rewards) || tx.meta.err === undefined ||
            JSON.stringify(tx.meta.err) !== JSON.stringify(row.err) ||
            (row.transactionIndex != null && row.transactionIndex !== index) ||
            (row.blockTime != null && row.blockTime !== block.blockTime) ||
            (tx.version !== 'legacy' && (![0, 1].includes(tx.version) || tx.version > cfg.maxSupportedTransactionVersion))) {
          found.set(sig, null);
          continue;
        }
        found.set(sig, { transaction: tx.transaction, meta: tx.meta, version: tx.version, slot,
          blockTime: block.blockTime, transactionIndex: index });
      }
      let used = 0;
      for (const [sig, body] of found) if (body) { data[wants.get(sig)] = body; used++; }
      if (used) this.stats.used++;
      this.stats.bodies += used;
    }
  }

  async fetch(slot, cfg, maxBytes) {
    const h = this.holders;
    if (!h.pool.room('getBlock', 'background') || !h.acquire(maxBytes)) {
      this.stats.skipped++;
      return;
    }
    let bytes = maxBytes;
    try {
      this.stats.attempts++;
      const r = await h.pool.call('getBlock', [slot, { ...cfg, transactionDetails: 'full', rewards: true }],
        { priority: 'background', historyOnly: true, maxWaitMs: 0, maxBytes, singleAttempt: true, exact: true });
      if (r.error || !r.result || !Number.isSafeInteger(r.bytes) || r.bytes < 0 || r.bytes > maxBytes) return;
      bytes = r.bytes;
      return r.result;
    } catch { /* optional optimization, use normal body workers */ }
    finally {
      h.release(bytes);
      this.stats.bytesCharged += bytes;
    }
  }
}
