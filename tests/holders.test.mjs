// Upgrades item 1: holder lists from one getProgramAccounts snapshot per mint.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { Pool } from '../src/pool.mjs';
import { start } from '../src/server.mjs';
import { DEFAULT_TUNNEL_DECLINE } from '../src/upstreams.mjs';
import { Holders, TOKEN, TOKEN_2022, base58, uiString, reuseMs } from '../src/holders.mjs';
import { fakeRpc, up, tmp, sleep } from './helpers.mjs';

const addr = n => base58(Buffer.alloc(32, n));
const TOKEN_HOST = 'rpc.example.com', TOKEN_PATH = 'h'.repeat(43);

// A token account: mint 0..32, owner 32..64, amount 64..72, state 108 (2 frozen), delegated amount 121..129.
function account({ owner = 1, amount = 0n, frozen = false, delegated = 0n }) {
  const b = Buffer.alloc(165);
  Buffer.alloc(32, owner).copy(b, 32);
  b.writeBigUInt64LE(amount, 64);
  b[108] = frozen ? 2 : 1;
  b.writeBigUInt64LE(delegated, 121);
  return b;
}
function mintData(decimals, size = 82) {
  const b = Buffer.alloc(size);
  b[44] = decimals; b[45] = 1;
  if (size > 165) b[165] = 1;
  return b;
}

// mints: { [mint]: { program, decimals, accounts: [{ address, owner, amount, frozen, delegated }], size } }
// others: { [address]: { owner, data } } for accounts that are not mints.
async function holderChain(mints, { others = {}, delayMs = 0, onGpa = null } = {}) {
  let running = 0;
  const seen = { maxRunning: 0, gpa: [] };
  const rpc = await fakeRpc(async m => {
    if (m.method === 'getAccountInfo') {
      const x = mints[m.params[0]], o = others[m.params[0]];
      if (x) return { result: { context: { slot: 1 }, value: { owner: x.program, lamports: 1, executable: false, data: [mintData(x.decimals, x.size).toString('base64'), 'base64'] } } };
      if (o) return { result: { context: { slot: 1 }, value: { owner: o.owner, lamports: 1, executable: false, data: [o.data.toString('base64'), 'base64'] } } };
      return { result: { context: { slot: 1 }, value: null } };
    }
    if (m.method === 'getProgramAccounts') {
      seen.gpa.push(m.params);
      running++; seen.maxRunning = Math.max(seen.maxRunning, running);
      try {
        if (delayMs) await sleep(delayMs);
        const extra = onGpa?.(m);
        if (extra) return extra;
        const [program, cfg] = m.params, mint = cfg.filters[0].memcmp.bytes, x = mints[mint];
        const { offset, length } = cfg.dataSlice;
        const value = x && x.program === program ? x.accounts.map(a => ({ pubkey: a.address, account: { owner: program, lamports: 1, executable: false, rentEpoch: 0, data: [account(a).subarray(offset, offset + length).toString('base64'), 'base64'] } })) : [];
        return { result: { context: { slot: 4242 }, value } };
      } finally { running--; }
    }
    return { result: null };
  });
  return { rpc, seen, gpa: () => rpc.calls.filter(c => c === 'getProgramAccounts').length };
}

async function boot(chain, holderOptions = {}, cfg = null) {
  const dir = tmp();
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: TOKEN_HOST, token: TOKEN_PATH }));
  if (cfg) writeFileSync(join(dir, 'upstreams.json'), JSON.stringify(cfg));
  const s = await start({ port: 0, upstreams: [up('a', chain.rpc.url)], wsUrl: 'ws://127.0.0.1:9', dataDir: dir, holderOptions });
  const post = (body, tunnel = false) => new Promise(resolve => {
    const headers = tunnel ? { host: TOKEN_HOST, 'cf-ray': 'x', 'content-type': 'application/json' } : { host: '127.0.0.1', 'content-type': 'application/json' };
    const req = http.request({ host: '127.0.0.1', port: s.port, path: tunnel ? `/t/${TOKEN_PATH}` : '/', method: 'POST', headers }, res => {
      let b = ''; res.on('data', x => { b += x; }); res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(b), text: b }));
    });
    req.end(JSON.stringify(body));
  });
  const rpc = async (method, params, tunnel = false) => post({ jsonrpc: '2.0', id: 1, method, params }, tunnel);
  const status = async () => (await fetch(`http://127.0.0.1:${s.port}/status`)).json();
  return { s, post, rpc, status, done: async () => { await s.stop(); chain.rpc.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}

test('base58, exact decimal strings and the reuse time', () => {
  assert.equal(base58(Buffer.alloc(32)), '1'.repeat(32));
  assert.equal(base58(Buffer.from('hello world')), 'StV1DL6CwTryKyV');
  assert.equal(uiString(1500000n, 6), '1.5');
  assert.equal(uiString(1000000n, 6), '1');
  assert.equal(uiString(5n, 6), '0.000005');
  assert.equal(uiString(0n, 9), '0');
  assert.equal(uiString(42n, 0), '42');
  assert.equal(uiString(2n ** 64n - 1n, 9), '18446744073.709551615');
  assert.equal(reuseMs(0), 10_000, 'floor 10 s');
  assert.equal(reuseMs(4_900_000), 19_600, '250 KB per second');
  assert.equal(reuseMs(24_800_000), 99_200);
  assert.equal(reuseMs(300_000_000), 900_000, 'cap 15 min');
});

test('getTokenLargestAccounts: the 20 largest, ties by address, exact strings, the call sent upstream', async () => {
  const A = addr(200), accounts = [];
  for (let i = 0; i < 25; i++) accounts.push({ address: addr(100 - i), owner: i, amount: BigInt((i % 5) * 1_000_000 + 500_000) });
  accounts.push({ address: addr(7), amount: 2n ** 60n });   // above 2^53
  const chain = await holderChain({ [A]: { program: TOKEN_2022, decimals: 6, accounts } });
  const { rpc, done } = await boot(chain);
  const r = await rpc('getTokenLargestAccounts', [A, { commitment: 'confirmed' }]);
  assert.equal(r.status, 200);
  const v = r.body.result.value;
  assert.equal(r.body.result.context.slot, 4242);
  assert.equal(v.length, 20);
  assert.deepEqual(v[0], { address: addr(7), amount: (2n ** 60n).toString(), decimals: 6, uiAmount: Number('1152921504606.846976'), uiAmountString: '1152921504606.846976' });
  assert.deepEqual(v[1], { address: [addr(96), addr(91), addr(86), addr(81), addr(76)].sort()[0], amount: '4500000', decimals: 6, uiAmount: 4.5, uiAmountString: '4.5' });
  for (let i = 1; i < v.length; i++) {
    const a = BigInt(v[i - 1].amount), b = BigInt(v[i].amount);
    assert.ok(a > b || (a === b && v[i - 1].address < v[i].address), `order at ${i}`);
  }
  assert.deepEqual(chain.seen.gpa[0], [TOKEN_2022, { encoding: 'base64', commitment: 'confirmed', withContext: true, dataSlice: { offset: 32, length: 97 }, filters: [{ memcmp: { offset: 0, bytes: A } }] }]);
  await done();
});

test('zero balances fill up to 20 only when fewer hold anything; decimals 0 and 9', async () => {
  const Z = addr(201), N = addr(202);
  const zero = [{ address: addr(50), amount: 0n }, { address: addr(40), amount: 0n }, { address: addr(60), amount: 7n }, { address: addr(30), amount: 9n }];
  const nine = [{ address: addr(11), amount: 2n ** 64n - 1n }, { address: addr(12), amount: 1n }];
  const chain = await holderChain({ [Z]: { program: TOKEN, decimals: 0, accounts: zero }, [N]: { program: TOKEN, decimals: 9, accounts: nine } });
  const { rpc, done } = await boot(chain);
  const z = (await rpc('getTokenLargestAccounts', [Z])).body.result.value;
  assert.deepEqual(z.map(x => x.amount), ['9', '7', '0', '0']);
  assert.deepEqual(z.slice(2).map(x => x.address), [addr(40), addr(50)].sort());
  assert.deepEqual(z[0], { address: addr(30), amount: '9', decimals: 0, uiAmount: 9, uiAmountString: '9' });
  const n = (await rpc('getTokenLargestAccounts', [N])).body.result.value;
  assert.deepEqual(n.map(x => x.uiAmountString), ['18446744073.709551615', '0.000000001']);
  assert.equal(n[1].uiAmount, 1e-9);
  // 25 holders: no zero balance makes the list.
  const many = Array.from({ length: 25 }, (_, i) => ({ address: addr(i + 1), amount: BigInt(i + 1) }));
  many.push({ address: addr(0), amount: 0n });
  const M = addr(203), chain2 = await holderChain({ [M]: { program: TOKEN, decimals: 0, accounts: many } });
  const b2 = await boot(chain2);
  const m = (await b2.rpc('getTokenLargestAccounts', [M])).body.result.value;
  assert.equal(m.length, 20);
  assert.ok(m.every(x => x.amount !== '0'));
  await b2.done(); await done();
});

test('ten concurrent calls cost one snapshot; it is reused for its reuse time, then fetched again', async () => {
  const A = addr(210);
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 6, accounts: [{ address: addr(1), amount: 5n }] } }, { delayMs: 100 });
  const { rpc, done, status } = await boot(chain, { minReuseMs: 400 });
  const all = await Promise.all(Array.from({ length: 10 }, (_, i) => rpc(i % 2 ? 'getTokenLargestAccounts' : 'getTokenAccounts', i % 2 ? [A] : { mint: A })));
  assert.ok(all.every(r => r.status === 200 && !r.body.error));
  assert.equal(chain.gpa(), 1);
  assert.equal(chain.rpc.calls.filter(c => c === 'getAccountInfo').length, 1, 'the mint is read once');
  await rpc('getTokenLargestAccounts', [A]);
  assert.equal(chain.gpa(), 1, 'inside the reuse time');
  await sleep(450);
  await rpc('getTokenLargestAccounts', [A]);
  assert.equal(chain.gpa(), 2, 'after the reuse time');
  assert.equal(chain.rpc.calls.filter(c => c === 'getAccountInfo').length, 1, 'mint info is kept');
  const h = (await status()).holders;
  assert.equal(h.mints, 1);
  assert.equal(h.fetches, 2);
  assert.ok(h.bytes > 0);
  assert.equal(h.failures, 0);
  await done();
});

test('one holder fetch at a time across mints', async () => {
  const A = addr(220), B = addr(221);
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts: [{ address: addr(1), amount: 1n }] }, [B]: { program: TOKEN_2022, decimals: 0, accounts: [{ address: addr(2), amount: 2n }] } }, { delayMs: 150 });
  const { rpc, done } = await boot(chain);
  const [a, b] = await Promise.all([rpc('getTokenLargestAccounts', [A]), rpc('getTokenLargestAccounts', [B])]);
  assert.equal(a.body.result.value[0].amount, '1');
  assert.equal(b.body.result.value[0].amount, '2');
  assert.equal(chain.seen.maxRunning, 1);
  await done();
});

test('the size guard: an oversized answer is an error, the mint is marked for an hour, 503 through the tunnel, 200 locally', async () => {
  const A = addr(230);
  const accounts = Array.from({ length: 300 }, (_, i) => { const b = Buffer.alloc(32, 9); b.writeUInt16BE(i); return { address: base58(b), amount: 1n }; });
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts } });
  const { rpc, status, done } = await boot(chain, { maxBytes: 20_000 });
  const local = await rpc('getTokenLargestAccounts', [A]);
  assert.equal(local.status, 200);
  assert.equal(local.body.error.code, -32000);
  assert.match(local.body.error.message, /too large to serve here/);
  assert.equal(chain.gpa(), 1);
  const viaTunnel = await rpc('getTokenAccounts', { mint: A }, true);
  assert.equal(viaTunnel.status, 503);
  assert.match(viaTunnel.body.error.message, /too large/);
  assert.equal(viaTunnel.text.includes('handBack'), false, 'the marker never reaches the JSON');
  assert.equal(chain.gpa(), 1, 'marked: no second fetch within the hour');
  const h = (await status()).holders;
  assert.deepEqual(h.tooLarge, [A]);
  assert.equal(h.failures, 2);
  assert.match(h.lastError, /too large/);
  await done();
});

test('the pool drops an oversized body while it arrives, without waiting for the rest', async () => {
  let finished = false;
  const timers = [];
  const srv = http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.write(`{"jsonrpc":"2.0","id":1,"result":"${'x'.repeat(50_000)}`);
      const t = setTimeout(() => { finished = true; res.end('"}'); }, 8_000);
      timers.push(t);
      res.on('close', () => clearTimeout(t));
    });
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  const p = new Pool([up('a', `http://127.0.0.1:${srv.address().port}`)]);
  const out = await p.call('getProgramAccounts', ['x'], { maxBytes: 20_000 });
  assert.equal(out.tooLarge, true);
  assert.match(out.error.message, /a answered getProgramAccounts with more than 20000 bytes/);
  assert.equal(finished, false, 'returned before the upstream finished sending');
  timers.forEach(clearTimeout);
  srv.closeAllConnections(); srv.close();
});

test('a fetch that cannot start in time fails, served from an older snapshot while it is young enough', async () => {
  const A = addr(240);
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts: [{ address: addr(1), amount: 3n }] } });
  // A budget of 1 byte: after the first fetch nothing starts again within the 30 s window.
  const { rpc, status, done } = await boot(chain, { minReuseMs: 500, waitMs: 200, budgetBytes: 1 });
  assert.equal((await rpc('getTokenLargestAccounts', [A])).body.result.value[0].amount, '3');
  await sleep(600);
  const stale = await rpc('getTokenLargestAccounts', [A]);
  assert.equal(stale.body.result.value[0].amount, '3', 'the older snapshot, under 4 times its reuse time');
  assert.equal((await status()).holders.staleServed, 1);
  await sleep(1500);
  const late = await rpc('getTokenLargestAccounts', [A], true);
  assert.equal(late.status, 503);
  assert.match(late.body.error.message, /could not start within 0\.2 s/);
  assert.equal(chain.gpa(), 1);
  await done();
});

test('an upstream failure is handed back through the tunnel and stays a JSON-RPC error locally', async () => {
  const A = addr(245);
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts: [] } }, { onGpa: () => ({ error: { code: -32010, message: 'excluded from account secondary indexes' } }) });
  const { rpc, done } = await boot(chain);
  const t = await rpc('getTokenLargestAccounts', [A], true);
  assert.equal(t.status, 503);
  assert.match(t.body.error.message, /failed upstream \(-32010/);
  const l = await rpc('getTokenLargestAccounts', [A]);
  assert.equal(l.status, 200);
  assert.equal(l.body.error.code, -32000);
  await done();
});

test('an address that is not a mint is a -32602 error, not handed back', async () => {
  const sys = addr(250), tokenAcct = addr(251), A = addr(252);
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts: [] } }, { others: { [sys]: { owner: '11111111111111111111111111111111', data: Buffer.alloc(0) }, [tokenAcct]: { owner: TOKEN, data: account({ amount: 5n }) } } });
  const { rpc, done } = await boot(chain);
  for (const a of [sys, tokenAcct, addr(253)]) {
    const r = await rpc('getTokenLargestAccounts', [a], true);
    assert.equal(r.status, 200, 'a real answer, not a fallback case');
    assert.deepEqual(r.body.error, { code: -32602, message: `homerpc: ${a} is not a token mint` });
  }
  assert.equal((await rpc('getTokenLargestAccounts', ['not an address'])).body.error.code, -32602);
  const empty = await rpc('getTokenLargestAccounts', [A]);
  assert.deepEqual(empty.body.result, { context: { slot: 4242 }, value: [] });
  assert.equal(chain.gpa(), 1);
  await done();
});

test('getTokenAccounts: sorted by address, paged by page and by cursor, zero balances, owner filter', async () => {
  const A = addr(150), OWNER = 77;
  const accounts = [];
  for (let i = 1; i <= 9; i++) accounts.push({ address: addr(i * 10), owner: i % 3 === 0 ? OWNER : i, amount: i === 5 ? 0n : 2n ** 60n + BigInt(i), frozen: i === 2, delegated: i === 4 ? 123n : 0n });
  const chain = await holderChain({ [A]: { program: TOKEN_2022, decimals: 6, accounts, size: 200 } });
  const { rpc, done } = await boot(chain);
  const sorted = accounts.filter(a => a.amount > 0n).map(a => a.address).sort();
  const p1 = await rpc('getTokenAccounts', { mint: A, limit: 3, page: 1 });
  assert.equal(p1.status, 200);
  const r1 = p1.body.result;
  assert.deepEqual(Object.keys(r1), ['last_indexed_slot', 'total', 'limit', 'cursor', 'token_accounts']);
  assert.deepEqual([r1.last_indexed_slot, r1.total, r1.limit], [4242, 3, 3]);
  assert.deepEqual(r1.token_accounts.map(x => x.address), sorted.slice(0, 3));
  assert.equal(r1.cursor, sorted[2]);
  const first = accounts.find(a => a.address === sorted[0]);
  assert.match(p1.text, new RegExp(`"amount":${(first.amount).toString()},`), 'the amount is an exact JSON number');
  assert.deepEqual(r1.token_accounts[0], { address: first.address, mint: A, owner: addr(first.owner), amount: Number(first.amount), delegated_amount: Number(first.delegated), frozen: first.frozen });
  const p3 = (await rpc('getTokenAccounts', { mint: A, limit: 3, page: 3 })).body.result;
  assert.deepEqual(p3.token_accounts.map(x => x.address), sorted.slice(6, 8));
  assert.equal(p3.cursor, undefined, 'no cursor on the last page');
  // Cursor walk covers the same rows.
  const walked = [];
  let cursor;
  for (let i = 0; i < 10; i++) {
    const r = (await rpc('getTokenAccounts', [{ mint: A, limit: 3, ...(cursor ? { cursor } : {}) }])).body.result;
    walked.push(...r.token_accounts.map(x => x.address));
    cursor = r.cursor;
    if (!cursor) break;
  }
  assert.deepEqual(walked, sorted);
  const zeros = (await rpc('getTokenAccounts', { mint: A, options: { showZeroBalance: true } })).body.result;
  assert.equal(zeros.total, 9);
  assert.equal(zeros.limit, 1000);
  assert.equal(zeros.token_accounts.find(x => x.address === addr(50)).amount, 0);
  const capped = (await rpc('getTokenAccounts', { mint: A, limit: 5000 })).body.result;
  assert.equal(capped.limit, 1000);
  const owned = (await rpc('getTokenAccounts', { mint: A, owner: addr(OWNER) })).body.result;
  assert.deepEqual(owned.token_accounts.map(x => x.address), [addr(30), addr(60), addr(90)].sort());
  assert.ok(owned.token_accounts.every(x => x.owner === addr(OWNER)));
  const frozen = zeros.token_accounts.find(x => x.address === addr(20));
  assert.equal(frozen.frozen, true);
  assert.equal(zeros.token_accounts.find(x => x.address === addr(40)).delegated_amount, 123);
  assert.match((await rpc('getTokenAccounts', { owner: addr(OWNER) })).body.error.message, /needs a DAS index without a mint/);
  assert.equal((await rpc('getTokenAccounts', { mint: A, page: 0 })).body.error.code, -32602);
  assert.equal(chain.gpa(), 1, 'every page came from one snapshot');
  await done();
});

test('the default tunnel decline list no longer holds the holder calls; a user list that names them still declines them', async () => {
  assert.equal(DEFAULT_TUNNEL_DECLINE.includes('getTokenLargestAccounts'), false);
  assert.equal(DEFAULT_TUNNEL_DECLINE.includes('getTokenAccounts'), false);
  const A = addr(160);
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts: [{ address: addr(1), amount: 1n }] } });
  const b = await boot(chain);
  const served = await b.rpc('getTokenLargestAccounts', [A], true);
  assert.equal(served.status, 200);
  assert.equal(served.body.result.value[0].amount, '1');
  await b.done();
  const chain2 = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts: [] } });
  const b2 = await boot(chain2, {}, { tunnelDecline: ['getTokenLargestAccounts', 'getTokenAccounts'] });
  assert.equal((await b2.rpc('getTokenLargestAccounts', [A], true)).status, 503);
  assert.equal((await b2.rpc('getTokenAccounts', { mint: A }, true)).status, 503);
  assert.equal(chain2.rpc.calls.length, 0, 'declined without touching the pool');
  await b2.done();
});

test('a batch through the tunnel with a failing holder call goes to the fallback whole', async () => {
  const A = addr(170);
  const chain = await holderChain({ [A]: { program: TOKEN, decimals: 0, accounts: [] } }, { onGpa: () => ({ status: 500, body: '<html>' }) });
  const { post, done } = await boot(chain);
  const r = await post([{ jsonrpc: '2.0', id: 1, method: 'getSlot', params: [] }, { jsonrpc: '2.0', id: 2, method: 'getTokenLargestAccounts', params: [A] }], true);
  assert.equal(r.status, 503);
  assert.equal(r.body.length, 2);
  assert.match(r.body[1].error.message, /failed upstream \(-32000 homerpc: a HTTP 500\)/);
  await done();
});

test('reused holder pages seek strictly after the cursor and keep zero and owner filters separate', async () => {
  const h = new Holders(), mint = addr(7);
  const set = addresses => h.snaps.set(mint, { at: Date.now(), reuse: Infinity, slot: 1,
    rows: addresses.map((address, i) => ({ address, owner: addr(i % 2 + 1), amount: BigInt(i), delegated: 0n })) });
  set(['b', 'd', 'f', 'h']);
  const read = async opts => (await h.tokenAccounts([{ mint, ...opts }])).result.token_accounts.map(x => x.address);
  assert.deepEqual(await read({ cursor: 'd' }), ['f', 'h']);
  assert.deepEqual(await read({ cursor: 'e', owner: addr(1) }), ['f']);
  assert.deepEqual(await read({ cursor: 'z' }), []);
  assert.deepEqual(await read({ cursor: 'a', options: { showZeroBalance: true } }), ['b', 'd', 'f', 'h']);
  set(['m', 'n']);
  assert.deepEqual(await read({}), ['n']);
});
