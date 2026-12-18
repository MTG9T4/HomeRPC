// Transaction bodies. A landed transaction never changes, so each one costs a free upstream call only once.
// Settled bodies live on disk. Young ones (under SETTLE_SECS) could still drop out on a fork, so they wait in memory,
// served only to callers that asked for `confirmed` or `processed`, until getSignatureStatuses says finalized.
import { DatabaseSync } from 'node:sqlite';
import { gzipSync, gunzipSync } from 'node:zlib';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

export const SETTLE_SECS = 30;
const YOUNG_MAX = 3_000, DROP_SECS = 90;
const HOT_MAX = 512, HOT_BYTES = 8 * 2 ** 20;

const cfgOf = cfg => (typeof cfg === 'string' ? { encoding: cfg } : cfg || {});
const versionOf = tx => tx.version ?? 'legacy';

export class TxCache {
  constructor(file, { maxBytes = 5 * 2 ** 30, youngMax = YOUNG_MAX, settleSecs = SETTLE_SECS, dropSecs = DROP_SECS, now = Date.now } = {}) {
    mkdirSync(dirname(file), { recursive: true });
    this.db = new DatabaseSync(file);
    this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
      CREATE TABLE IF NOT EXISTS tx (k TEXT PRIMARY KEY, body BLOB NOT NULL, at INTEGER NOT NULL);
      CREATE INDEX IF NOT EXISTS tx_at ON tx(at);`);
    this.getQ = this.db.prepare('SELECT body FROM tx WHERE k = ?');
    this.putQ = this.db.prepare('INSERT OR REPLACE INTO tx (k, body, at) VALUES (?, ?, ?)');
    Object.assign(this, { maxBytes, youngMax, settleSecs, dropSecs, now });
    this.young = new Map();   // key -> { sig, tx, at }: at is the block time in ms, or arrival without one
    this.hot = new Map();
    this.hotBytes = 0; this.hotHits = 0;
    this.hits = 0; this.misses = 0; this.puts = 0; this.settled = 0; this.dropped = 0;
  }

  // One body per signature and encoding, whatever version the caller allowed: the version rules are applied on read.
  static key(sig, cfg) { return `${sig}|${cfgOf(cfg).encoding || 'json'}`; }
  // Keys written before 2026-11-10 also held maxSupportedTransactionVersion.
  static oldKeys(sig, cfg) { const e = cfgOf(cfg).encoding || 'json'; return [`${sig}|${e}|1`, `${sig}|${e}|0`, `${sig}|${e}|legacy`]; }

  // A body asked for with maxSupportedTransactionVersion carries `version`; one asked for without it is legacy and
  // carries none. Anything else goes upstream, so the caller gets the upstream's own error.
  static serve(tx, cfg) {
    const v = versionOf(tx), max = cfgOf(cfg).maxSupportedTransactionVersion;
    if (max !== undefined && max !== null) return v === 'legacy' || v <= max ? { ...tx, version: v } : null;
    if (v !== 'legacy') return null;
    const { version, ...rest } = tx;
    return rest;
  }

  // Retain only settled JSON. Parsing a private copy avoids sharing mutable nested fields between callers.
  remember(k, json) {
    const bytes = Buffer.byteLength(k) + Buffer.byteLength(json);
    const remove = key => { this.hotBytes -= this.hot.get(key).bytes; this.hot.delete(key); };
    if (this.hot.has(k)) remove(k);
    if (bytes > HOT_BYTES) return;
    while (this.hot.size >= HOT_MAX || this.hotBytes + bytes > HOT_BYTES) remove(this.hot.keys().next().value);
    this.hot.set(k, { json, bytes });
    this.hotBytes += bytes;
  }

  readDisk(k) {
    const row = this.getQ.get(k);
    if (!row) return null;
    const json = gunzipSync(row.body).toString(), body = JSON.parse(json);
    this.remember(k, json);
    return body;
  }
  writeDisk(k, tx) {
    const json = JSON.stringify(tx);
    this.putQ.run(k, gzipSync(json), Date.now());
    this.remember(k, json);
    if (++this.puts % 5000 === 0) this.trim();
  }

  // The body to serve for this request, or null. peek() is the same without counting a hit or miss.
  peek(sig, cfg) {
    const { hits, misses, hotHits } = this;
    const out = this.lookup(sig, cfg);
    Object.assign(this, { hits, misses, hotHits });
    return out;
  }
  lookup(sig, cfg) {
    const c = cfgOf(cfg), k = TxCache.key(sig, c);
    let tx = null;
    const y = this.young.get(k);
    if (y && ['confirmed', 'processed'].includes(c.commitment)) tx = y.tx;
    const hot = !tx && this.hot.get(k);
    if (hot) {
      this.hot.delete(k);
      this.hot.set(k, hot);
      tx = JSON.parse(hot.json);
    }
    if (!tx) tx = this.readDisk(k);
    if (!tx) {
      for (const old of TxCache.oldKeys(sig, c)) {
        tx = this.readDisk(old);
        if (tx) { tx = { ...tx, version: versionOf(tx) }; this.writeDisk(k, tx); break; }
      }
    }
    const out = tx && TxCache.serve(tx, c);
    if (out) { this.hits++; if (hot) this.hotHits++; } else this.misses++;
    return out;
  }

  // Keeps every body that passes through: settled to disk, young to memory.
  store(sig, cfg, tx) {
    if (!tx) return false;
    const k = TxCache.key(sig, cfg), body = { ...tx, version: versionOf(tx) };
    const at = tx.blockTime ? tx.blockTime * 1000 : this.now();
    if (this.now() - at >= this.settleSecs * 1000) { this.young.delete(k); this.writeDisk(k, body); return true; }
    this.young.delete(k);
    this.young.set(k, { sig, tx: body, at });
    while (this.young.size > this.youngMax) this.young.delete(this.young.keys().next().value);
    return true;
  }

  // Signatures of young bodies past settleSecs, for a status check.
  dueYoung() {
    const cut = this.now() - this.settleSecs * 1000, out = new Set();
    for (const y of this.young.values()) if (y.at <= cut) out.add(y.sig);
    return [...out];
  }

  // statuses: signature -> a getSignatureStatuses entry or null. Finalized goes to disk; unknown past dropSecs is dropped.
  settle(statuses) {
    const now = this.now();
    for (const [k, y] of [...this.young]) {
      if (!statuses.has(y.sig)) continue;
      const st = statuses.get(y.sig);
      if (st?.confirmationStatus === 'finalized') { this.young.delete(k); this.writeDisk(k, y.tx); this.settled++; }
      else if (!st && now - y.at >= this.dropSecs * 1000) { this.young.delete(k); this.dropped++; }
    }
  }

  size() {
    const n = q => Object.values(this.db.prepare(`PRAGMA ${q}`).get())[0];
    return n('page_count') * n('page_size');
  }
  trim() {
    if (this.size() <= this.maxBytes) return;
    this.hot.clear(); this.hotBytes = 0;
    this.db.exec('DELETE FROM tx WHERE k IN (SELECT k FROM tx ORDER BY at LIMIT (SELECT COUNT(*) / 5 FROM tx))');
    this.db.exec('PRAGMA wal_checkpoint(TRUNCATE); VACUUM');
  }
  status() {
    return { rows: this.db.prepare('SELECT COUNT(*) n FROM tx').get().n, mb: Math.round(this.size() / 2 ** 20), hits: this.hits, misses: this.misses, hotHits: this.hotHits, hotBytes: this.hotBytes, young: this.young.size, settled: this.settled, dropped: this.dropped };
  }
  close() { this.db.close(); }
}
