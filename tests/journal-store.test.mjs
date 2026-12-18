import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { JournalStore } from '../src/journal-store.mjs';

const mint = 'Coin1111111111111111111111111111111111pump';
const row = (slot, sig = String(slot)) => ({ mint, sig, slot, phase: 'confirmed', received: 1, source: 'live', logs: '[]' });
const events = [{ mint, ordinal: 0 }, { mint, ordinal: 1 }];
function open(t, opts) {
  const dir = mkdtempSync(join(tmpdir(), 'journal-'));
  const file = join(dir, 'journal.sqlite');
  const stores = [];
  t.after(() => {
    for (const s of stores) if (s.db.isOpen) s.close();
    rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  return () => {
    const s = new JournalStore(file, opts);
    stores.push(s);
    s.begin(mint, 10, new Set());
    return s;
  };
}

test('WAL, replay after restart, idempotence and rollback of a partial write', t => {
  const restart = open(t);
  let s = restart();
  assert.equal(s.db.prepare('PRAGMA journal_mode').get().journal_mode, 'wal');
  s.write(mint, () => s.put(row(11), events));
  const first = s.page(mint, { limit: 1 });
  assert.equal(first.hasMore, true);
  assert.equal(first.trades[0].ordinal, 0);
  s.close();
  s = restart();
  s.write(mint, () => s.put(row(11), events));
  const second = s.page(mint, { after: first.nextCursor });
  assert.deepEqual(second.trades.map(x => x.ordinal), [1]);
  assert.throws(() => s.write(mint, () => {
    s.put(row(12), events);
    s.q('UPDATE coins SET through=12').run();
    throw Error('power loss');
  }), /power loss/);
  const page = s.page(mint, { after: second.nextCursor });
  assert.equal(page.nextCursor, second.nextCursor);
  assert.deepEqual(page.trades, []);
  assert.equal(page.coverage.checkedThrough, null);
  assert.equal(s.stats(mint).trades, 2);
});

test('corrections and tombstones reach old cursors, same key does not duplicate', t => {
  const s = open(t)();
  s.write(mint, () => s.put(row(11), events));
  const after = s.page(mint).nextCursor;
  s.write(mint, () => s.put(row(12, '11'), events.slice(0, 1)));
  const changes = s.page(mint, { after });
  assert.deepEqual(changes.trades.map(t => [t.ordinal, t.op]), [[1, 'remove'], [0, 'upsert']]);
  s.write(mint, () => s.put({ ...row(12, '11'), phase: 'removed' }, []));
  assert.deepEqual(s.page(mint, { after: changes.nextCursor }).trades, [{ mint, signature: '11', ordinal: 0, op: 'remove' }]);
  assert.equal(s.stats(mint).trades, 0);
});

test('explicit holes split verified intervals, retention expires cursors and deletes whole slots', t => {
  const s = open(t, { maxRows: 4 })();
  s.write(mint, () => {
    s.put(row(10), events);
    s.put(row(10, 'other'), events);
    s.put({ ...row(12), hole: 'unknown' }, []);
    s.q('UPDATE coins SET through=15').run();
  });
  const p = s.page(mint);
  assert.deepEqual(p.coverage.intervals, [[10, 11], [13, 15]]);
  assert.equal(p.coverage.holes[0].reason, 'unknown');
  s.write(mint, () => { s.put(row(13), events); s.put(row(14), events); });
  assert.equal(s.page(mint).coverage.trimmed, 2);
  assert.deepEqual(s.page(mint).trades.map(t => t.slot), [13, 13, 14, 14]);
  for (const opts of [{ after: p.nextCursor }, { after: -1 }, { limit: 501 }, null])
    assert.throws(() => s.page(mint, opts), { code: -32602 });
  s.write(mint, () => s.put(row(12), []));
  assert.equal(s.stats(mint).holesFilled, 1);
  assert.deepEqual(s.coverage(mint).intervals, [[11, 15]]);
});
