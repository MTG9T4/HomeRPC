import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { decodeTrades, poolMints } from '../src/journal-decode.mjs';
import { CURVE } from '../src/journal-layouts.mjs';

const { sets, pools } = JSON.parse(readFileSync(new URL('fixtures/journal-mainnet.json', import.meta.url)));
const verified = new Map(Object.entries(pools).map(([k, v]) => [k, poolMints(v)]));
const mint = x => x.body.meta.preTokenBalances[0].mint;

test('recorded confirmed frames match finalized transactions, including failed execution', () => {
  for (const { frame, body } of Object.values(sets)) {
    assert.equal(frame.context.slot, body.slot);
    assert.equal(frame.value.signature, body.transaction.signatures[0]);
    assert.deepEqual(frame.value.logs, body.meta.logMessages);
    assert.deepEqual(frame.value.err, body.meta.err);
  }
  assert.deepEqual(decodeTrades(mint(sets.failed), sets.failed.frame.value, verified), { failed: true, trades: [] });
});

test('curve and AMM amounts stay in raw units, event ordinals survive nested invocations', () => {
  for (const [key, expected] of Object.entries({
    buy: [['buy', '148960752680', '9252643']], sell: [['sell', '1147859369996', '25698639']],
    multi: [['buy', '222530185370', '19753084'], ['sell', '222530185370', '19753083']],
    abuy: [['buy', '3073018857', '8197530']], asell: [['sell', '2320037546', '22311280']],
  })) {
    const x = sets[key], { trades } = decodeTrades(mint(x), x.frame.value, verified);
    assert.deepEqual(trades.map(t => [t.side, t.baseAmount, t.quoteAmount]), expected);
    assert.deepEqual(trades.map(t => t.ordinal), expected.map((_, i) => i));
    assert.deepEqual(decodeTrades('different', x.frame.value, verified).trades, []);
  }
});

test('AMM attribution requires verified pool owner and discriminator, never assume quote is the launched base', () => {
  const x = sets.abuy, missing = decodeTrades(mint(x), x.frame.value);
  assert.equal(missing.hole, 'pool');
  const a = pools[missing.pools[0]];
  assert.equal(poolMints({ ...a, owner: CURVE }), null);
  assert.equal(poolMints({ ...a, data: [Buffer.alloc(250).toString('base64'), 'base64'] }), null);
  assert.deepEqual(decodeTrades(mint(sets.amulti), sets.amulti.frame.value, verified).trades, []);
  const wsol = 'So11111111111111111111111111111111111111112';
  assert.deepEqual(decodeTrades(wsol, sets.amulti.frame.value, verified).trades.map(t => t.side), ['sell', 'buy']);
});

test('deliberately truncate real logs, require all trade CPIs or keep the entire hole', () => {
  for (const x of [sets.multi, sets.abuy, sets.asell]) {
    const v = x.frame.value, logs = [...v.logs.slice(0, -5), 'Log truncated'];
    assert.equal(decodeTrades(mint(x), { ...v, logs }, verified).hole, 'incompleteLogs');
    assert.deepEqual(decodeTrades(mint(x), { ...v, logs }, verified, x.body), decodeTrades(mint(x), v, verified));
    const incomplete = structuredClone(x.body);
    incomplete.meta.innerInstructions = [];
    assert.ok(decodeTrades(mint(x), { ...v, logs }, verified, incomplete).hole);
  }
});

test('scope, failed invocation, unknown layout, unsafe JS integer and missing event', () => {
  const x = sets.buy, data = x.frame.value.logs.find(l => l.startsWith('Program data: vdt'));
  const read = (bytes, id = CURVE, end = 'success') => decodeTrades(mint(x), {
    err: null, logs: [`Program ${id} invoke [1]`, 'Program log: Instruction: Buy',
      ...(bytes ? ['Program data: ' + bytes.toString('base64')] : []), `Program ${id} ${end}`],
  });
  const bytes = Buffer.from(data.slice(14), 'base64');
  assert.deepEqual(read(bytes, 'Other').trades, []);
  assert.deepEqual(read(bytes, CURVE, 'failed: custom error').trades, []);
  assert.ok(read(null).hole);
  assert.ok(read(bytes.subarray(0, -1)).hole);
  bytes.writeBigUInt64LE(2n ** 64n - 1n, 48);
  assert.equal(read(bytes).trades[0].baseAmount, '18446744073709551615');
  bytes[0] ^= 1;
  assert.equal(read(bytes).hole, 'unknownLayout');
});
