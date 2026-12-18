import { DatabaseSync } from 'node:sqlite';
import { randomUUID } from 'node:crypto';

const bad = message => ({ code: -32602, message: 'homerpcJournal: ' + message });
const validMint = mint => typeof mint === 'string' && /^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(mint);

// One evidence row per signature. A separate compacted change stream keeps the most recent
// version of every event key, including tombstones, for readers that saw a provisional trade.
export class JournalStore {
  constructor(file, { maxRows = 30_000, maxBytes = 64 * 2 ** 20 } = {}) {
    Object.assign(this, { maxRows, maxBytes });
    this.statements = new Map();
    this.db = new DatabaseSync(file);
    try {
      this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
        PRAGMA max_page_count=524288; PRAGMA wal_autocheckpoint=512; PRAGMA journal_size_limit=8388608;
        CREATE TABLE IF NOT EXISTS coins(
          mint TEXT PRIMARY KEY, generation TEXT, touched INTEGER, start INTEGER, through INTEGER,
          trimmed INTEGER DEFAULT 0, n INTEGER DEFAULT 0, bytes INTEGER DEFAULT 0,
          filled INTEGER DEFAULT 0, needed INTEGER DEFAULT 0, requests INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS evidence(
          mint TEXT REFERENCES coins ON DELETE CASCADE, sig TEXT, slot INTEGER, phase TEXT,
          source TEXT, received INTEGER, logs TEXT, err TEXT, blockTime INTEGER, position INTEGER,
          hole TEXT, pools TEXT, tracked INTEGER, needed INTEGER, retry INTEGER, size INTEGER,
          PRIMARY KEY(mint,sig));
        CREATE INDEX IF NOT EXISTS slots ON evidence(mint,slot);
        CREATE INDEX IF NOT EXISTS pending ON evidence(mint,retry,slot) WHERE hole IS NOT NULL;
        CREATE INDEX IF NOT EXISTS comparison ON evidence(mint,tracked,phase,hole,err);
        CREATE TABLE IF NOT EXISTS events(
          seq INTEGER PRIMARY KEY AUTOINCREMENT, mint TEXT, sig TEXT, ordinal INTEGER, payload TEXT,
          UNIQUE(mint,sig,ordinal), FOREIGN KEY(mint,sig) REFERENCES evidence ON DELETE CASCADE);
        CREATE INDEX IF NOT EXISTS replay ON events(mint,seq);
        CREATE INDEX IF NOT EXISTS active_events ON events(mint) WHERE payload IS NOT NULL;`);
    } catch (e) { this.db.close(); throw e; }
  }

  q(sql) {
    if (!this.statements.has(sql)) this.statements.set(sql, this.db.prepare(sql));
    return this.statements.get(sql);
  }

  write(mint, fn) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      fn();
      this.trim(mint);
      this.db.exec('COMMIT');
    } catch (e) {
      if (this.db.isTransaction) this.db.exec('ROLLBACK');
      throw e;
    }
  }

  begin(mint, slot, active) {
    this.write(mint, () => {
      this.q(`INSERT INTO coins(mint,generation,touched,start) VALUES(?,?,?,?)
        ON CONFLICT(mint) DO UPDATE SET touched=CASE WHEN start IS NULL THEN touched ELSE excluded.touched END`)
        .run(mint, randomUUID(), Date.now(), slot);
      const all = this.q('SELECT mint FROM coins ORDER BY touched').all();
      if (all.length > 10) this.q('DELETE FROM coins WHERE mint=?').run(all.find(c => !active.has(c.mint) && c.mint !== mint).mint);
    });
  }

  coin(mint) { return this.q('SELECT * FROM coins WHERE mint=?').get(mint); }
  row(mint, sig) { return this.q('SELECT * FROM evidence WHERE mint=? AND sig=?').get(mint, sig); }
  due(mint, now) {
    return this.q('SELECT * FROM evidence WHERE mint=? AND hole IS NOT NULL AND retry<=? ORDER BY retry,slot LIMIT 1').get(mint, now);
  }

  oldest(mint, now) {
    return this.q(`SELECT * FROM evidence WHERE mint=? AND hole IS NOT NULL AND retry<=?
      AND (phase='finalized' OR hole='pool' OR (hole='verify' AND slot<=(SELECT through FROM coins WHERE mint=?)))
      ORDER BY slot,received,sig LIMIT 1`).get(mint, now, mint);
  }

  // Always inside write(). Commit raw evidence, all changes, and the scan boundary together.
  put(r, trades) {
    const { mint, sig, slot, phase, source, received, logs, err, blockTime, position, hole, pools, tracked, needed, retry } = r;
    const old = this.row(mint, sig);
    const size = Buffer.byteLength(logs ?? '') + 512 + (trades ? Buffer.byteLength(JSON.stringify(trades)) : 0);
    const bytes = trades ? size : old?.size ?? size;
    this.q(`INSERT INTO evidence VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
      ON CONFLICT(mint,sig) DO UPDATE SET slot=excluded.slot, phase=excluded.phase, source=excluded.source,
      received=excluded.received, logs=excluded.logs, err=excluded.err, blockTime=excluded.blockTime,
      position=excluded.position, hole=excluded.hole, pools=excluded.pools, tracked=excluded.tracked,
      needed=excluded.needed, retry=excluded.retry, size=excluded.size`)
      .run(mint, sig, slot, phase, source, received, logs ?? null, err ?? null, blockTime ?? null, position ?? null,
        hole ?? null, pools ?? null, tracked ?? 0, needed ?? 0, retry ?? 0, bytes);
    this.q(`UPDATE coins SET n=n+?, bytes=bytes+?, filled=filled+?, needed=needed+? WHERE mint=?`)
      .run(+!old, bytes - (old?.size ?? 0), +(!!old?.hole && !hole && phase !== 'removed'), +!!needed - (old?.needed ?? 0), mint);
    if (!trades) return;
    const previous = this.q('SELECT ordinal,payload FROM events WHERE mint=? AND sig=?').all(mint, sig);
    const next = new Map(trades.map(t => [t.ordinal, JSON.stringify(t)]));
    const change = this.q('INSERT OR REPLACE INTO events(mint,sig,ordinal,payload) VALUES(?,?,?,?)');
    for (const e of previous) {
      if (e.payload && !next.has(e.ordinal)) change.run(mint, sig, e.ordinal, null);
      if (old.slot === slot && next.get(e.ordinal) === e.payload) next.delete(e.ordinal);
    }
    for (const [ordinal, payload] of next) change.run(mint, sig, ordinal, payload);
  }

  trim(mint) {
    const c = this.coin(mint);
    if (c.n <= this.maxRows && c.bytes <= this.maxBytes) return;
    // Trim whole slots in batches. Invalidate old cursors even if only undecoded evidence expired.
    let n = c.n, bytes = c.bytes, start = c.start;
    for (const r of this.q('SELECT slot,size FROM evidence WHERE mint=? ORDER BY slot').iterate(mint)) {
      if (r.slot >= start && n <= this.maxRows * .9 && bytes <= this.maxBytes * .9) break;
      start = r.slot + 1;
      n--; bytes -= r.size;
    }
    this.q('DELETE FROM evidence WHERE mint=? AND slot<?').run(mint, start);
    this.q('UPDATE coins SET n=?,bytes=?,start=?,trimmed=trimmed+?,generation=? WHERE mint=?')
      .run(n, bytes, start, c.n - n, randomUUID(), mint);
  }

  coverage(mint) {
    const { start, through, trimmed } = this.coin(mint);
    const gaps = this.q(`SELECT slot,sig AS signature,hole AS reason FROM evidence
      WHERE mint=? AND hole IS NOT NULL ORDER BY slot,sig LIMIT 101`).all(mint);
    const intervals = [];
    let next = start;
    for (const g of gaps) {
      if (through == null || g.slot > through) break;
      if (g.slot > next) intervals.push([next, g.slot - 1]);
      next = g.slot + 1;
    }
    if (gaps.length <= 100 && through != null && next <= through) intervals.push([next, through]);
    return { start, checkedThrough: through, intervals, trimmed, holes: gaps.slice(0, 100), moreHoles: gaps.length > 100 };
  }

  page(mint, options = {}) {
    if (!validMint(mint) || !options || typeof options !== 'object' || Array.isArray(options)) throw bad('expected [mint, {after, limit}]');
    const { after = null, limit = 100 } = options;
    if (!Number.isInteger(limit) || limit < 1 || limit > 500) throw bad('limit must be 1..500');
    const coin = this.coin(mint);
    if (!coin) throw bad('no retained journal for this mint');
    const prefix = coin.generation + '.', seq = after === null ? 0 : Number(String(after).slice(prefix.length));
    const high = this.q('SELECT coalesce(max(seq),0) AS n FROM events WHERE mint=?').get(mint).n;
    if (after !== null && (after !== prefix + seq || !Number.isSafeInteger(seq) || seq < 0 || seq > high))
      throw bad('invalid or expired cursor, restart without after');
    const rows = this.q(`SELECT seq,e.sig AS signature,ordinal,payload,slot,phase AS commitment,blockTime,position AS transactionIndex
      FROM events e JOIN evidence r USING(mint,sig) WHERE e.mint=? AND seq>? ORDER BY seq LIMIT ?`).all(mint, seq, limit + 1);
    const hasMore = rows.length > limit;
    if (hasMore) rows.pop();
    const trades = rows.map(({ seq, payload, ...keys }) => payload ? { ...keys, ...JSON.parse(payload), op: 'upsert' }
      : { mint, signature: keys.signature, ordinal: keys.ordinal, op: 'remove' });
    return { mint, trades, hasMore, nextCursor: prefix + (rows.at(-1)?.seq ?? seq), coverage: this.coverage(mint) };
  }

  stats(mint) {
    const { start, through, trimmed, filled, needed, requests } = this.coin(mint);
    const counts = this.q(`SELECT min(received) FILTER(WHERE hole IS NOT NULL) AS oldestHoleAt, count(*) FILTER(WHERE hole IS NOT NULL) AS holesOpen,
      count(*) FILTER(WHERE phase='removed') AS removed,
      count(*) FILTER(WHERE tracked=1 AND (hole IS NOT NULL OR phase='removed' OR err IS NOT NULL)) AS trackerOnly,
      count(*) FILTER(WHERE tracked=0 AND hole IS NULL AND phase!='removed' AND err IS NULL) AS journalOnly,
      count(*) FILTER(WHERE tracked=1 AND hole IS NULL AND phase!='removed' AND err IS NULL) AS both
      FROM evidence WHERE mint=?`).get(mint);
    const trades = this.q('SELECT count(*) AS n FROM events WHERE mint=? AND payload IS NOT NULL').get(mint).n;
    return { mint, start, checkedThrough: through, trimmed, trades, ...counts, oldestHoleAgeMs: counts.oldestHoleAt == null ? null : Math.max(0, Date.now() - counts.oldestHoleAt), holesFilled: filled, bodiesNeeded: needed, bodyRequests: requests };
  }

  close() { this.db.close(); }
}
