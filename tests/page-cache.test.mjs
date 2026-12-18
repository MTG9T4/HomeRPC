import test from 'node:test';
import assert from 'node:assert/strict';
import { Gateway } from '../src/gateway.mjs';

const page = { before: 'cursor', limit: 2, commitment: 'confirmed' };
const rows = ['a', 'b'].map(signature => ({ signature, confirmationStatus: 'finalized' }));
function fixture(t) {
  const state = { now: 0, calls: [], reply: { result: rows } };
  const pool = { call: async (_, params) => { state.calls.push(params); return state.reply; } };
  const g = new Gateway({ pool, now: () => state.now });
  t.after(() => g.stop());
  return { state, g, ask: (opts, address = 'coin') => g.rpc('getSignaturesForAddress', [address, opts]) };
}

test('finalized older pages serve independent until cuts, expire, and never hide the head', async t => {
  const { state, ask, g } = fixture(t);
  assert.deepEqual((await ask({ ...page, until: 'a' })).result, []);
  assert.deepEqual((await ask({ commitment: 'confirmed', limit: 2, before: 'cursor', until: 'b' })).result, rows.slice(0, 1));
  state.now = 1999;
  assert.deepEqual((await ask(page)).result, rows);
  assert.deepEqual(state.calls, [['coin', page]]);
  assert.equal(g.sharing.pageHits, 2);
  state.now++;
  await ask(page);
  await ask({ limit: 2 });
  state.reply = { result: [{ signature: 'new' }, ...rows] };
  assert.equal((await ask({ limit: 2 })).result[0].signature, 'new');
  assert.equal(state.calls.length, 4);
});

test('commitment, address, cursor, limit and minimum context never cross, repair bypasses reuse', async t => {
  const { state, ask, g } = fixture(t);
  await ask(page);
  await ask({ ...page, commitment: 'finalized' });
  await ask(page, 'other');
  await ask({ ...page, before: 'other' });
  await ask({ ...page, limit: 3 });
  for (let i = 0; i < 2; i++) await ask({ ...page, minContextSlot: 12 });
  await g.signatures('coin', page, { priority: 'background' });
  assert.equal(state.calls.length, 8);
});

test('nulls, errors, partial and unfinalized pages never stick', async t => {
  const { state, ask } = fixture(t);
  for (const reply of [{ result: null }, { error: { code: -1 } }, { result: rows.slice(1) },
    { result: [rows[0], { signature: 'b', confirmationStatus: 'confirmed' }] }]) {
    state.reply = reply;
    assert.deepEqual(await ask(page), reply);
    assert.deepEqual(await ask(page), reply);
  }
  assert.equal(state.calls.length, 8);
});

test('page count and serialized byte caps evict the oldest and bypass oversized pages', async t => {
  const { state, ask, g } = fixture(t);
  for (let i = 0; i < 65; i++) await ask(page, 'coin' + i);
  assert.equal(g.pages.size, 64);
  await ask(page, 'coin0');
  assert.equal(state.calls.length, 66);
  state.reply = { result: [{ ...rows[0], memo: 'm'.repeat(2200000) }, rows[1]] };
  await ask(page, 'big1');
  await ask(page, 'big2');
  assert.equal(g.pages.size, 1);
  assert.ok(g.pageBytes <= 4 * 2 ** 20);
  state.reply = { result: [{ ...rows[0], memo: 'm'.repeat(4200000) }, rows[1]] };
  await ask(page, 'huge');
  await ask(page, 'huge');
  assert.equal(state.calls.length, 70);
  assert.equal(g.pages.size, 1);
});
