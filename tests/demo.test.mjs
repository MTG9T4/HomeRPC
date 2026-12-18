// `homerpc demo` against fakes: it passes on a healthy chain, counts real upstream calls, and says FAIL when a claim
// does not hold. Nothing here reaches the network.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { runDemo, ACCOUNTS } from '../src/demo.mjs';
import { SAMPLE } from '../src/overflow.mjs';
import { fakeChain, fakeRpc, up } from './helpers.mjs';

async function boot({ slot = 500, age = 3600, found = true } = {}) {
  const chain = await fakeChain({ autoSlot: false });
  const handler = m => {
    if (m.method === 'getSlot') return { result: 500 };
    if (m.method === 'getTransaction') return { result: found ? { slot: 1, version: 0, blockTime: Math.floor(Date.now() / 1000) - age, meta: { err: null }, transaction: { signatures: [m.params[0]] } } : null };
    const value = { data: ['', 'base64'], owner: ACCOUNTS[0], lamports: 1, executable: false, rentEpoch: 0, space: 0 };
    if (m.method === 'getAccountInfo') return { result: { context: { slot: 500 }, value } };
    if (m.method === 'getMultipleAccounts') return { result: { context: { slot: 500 }, value: m.params[0].map(() => value) } };
    return { result: null };
  };
  const rpc = await fakeRpc(handler), direct = await fakeRpc(() => ({ result: slot }));
  let n = 500;
  const ticker = setInterval(() => chain.slot(++n), 30), lines = [];
  const run = extra => runDemo({ direct: direct.url, options: { upstreams: [up('fake', rpc.url)], wsUrl: chain.url }, print: t => lines.push(t), slotCount: 3, ...extra });
  return { run, rpc, text: () => lines.join('\n'), close: () => { clearInterval(ticker); chain.close(); rpc.close(); direct.close(); } };
}

test('a healthy chain passes every check with real call counts, and leaves nothing behind', { timeout: 30_000 }, async () => {
  const left = () => readdirSync(tmpdir()).filter(f => f.startsWith('homerpc-demo-')).sort();
  const before = left(), b = await boot();
  try {
    assert.equal(await b.run(), true, b.text());
    assert.equal(b.rpc.calls.filter(m => m === 'getTransaction').length, 1);
    assert.deepEqual(b.rpc.calls.filter(m => /Account/.test(m)), ['getMultipleAccounts']);
    assert.match(b.text(), /the same slot/);
    assert.match(b.text(), /4 reads, 1 call to Solana/);
    assert.match(b.text(), new RegExp(`${ACCOUNTS.length} answers in .*, 1 call to Solana`));
    assert.match(b.text(), new RegExp(`4 of 4 checks passed. HomeRPC made ${b.rpc.calls.length} calls to Solana in all`));
    assert.doesNotMatch(b.text(), /FAIL|\x1b/, 'no failure or colour code');
    for (const path of [homedir(), tmpdir()]) assert.equal(b.text().includes(path), false, 'no local path, so a recording is safe to share');
    assert.deepEqual(left(), before);
  } finally { b.close(); }
});

test('a claim that does not hold is a FAIL, never a PASS', { timeout: 60_000 }, async () => {
  const cases = [[{ slot: 900 }, /FAIL {2}400 slots apart/], [{ age: 5 }, /FAIL {2}4 calls to Solana\. A transaction under a minute old/], [{ found: false }, /FAIL {2}the transaction was not found/]];
  for (const [chain, expected] of cases) {
    const b = await boot(chain);
    try {
      assert.equal(await b.run(), false);
      assert.match(b.text(), expected);
      assert.match(b.text(), /3 of 4 checks passed/);
    } finally { b.close(); }
  }
});

test('anything that is not a signature is refused before a server starts', async () => {
  for (const signature of ['hello', ACCOUNTS[1], SAMPLE + '0']) await assert.rejects(runDemo({ signature }), /not a transaction signature/);
});
