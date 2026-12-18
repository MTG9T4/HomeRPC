// Upgrades item 3: send relays (Jito). Fake regular upstreams and fake relays only; nothing is sent anywhere real.
import test from 'node:test';
import assert from 'node:assert/strict';
import { writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { Pool, DEFAULT_UPSTREAMS, DEFAULT_RELAYS, relayCooldown, BusyError } from '../src/pool.mjs';
import { loadUpstreams, validateConfig } from '../src/upstreams.mjs';
import { runCheck } from '../src/check.mjs';
import { fakeRpc, up, tmp, sleep, until } from './helpers.mjs';

const relay = (name, url) => ({ name, url, rps: 0.9, methodRps: 0.9, burst: 1, history: false, relay: true, only: ['sendTransaction'] });
const SITE = { encoding: 'base64', preflightCommitment: 'confirmed', maxRetries: 5 };
const params = m => m.params;

test('the defaults hold two Jito relays for sends only, at 0.9 a second with a burst of 1', () => {
  assert.deepEqual(DEFAULT_RELAYS.map(u => [u.name, u.url]), [
    ['jito-slc', 'https://slc.mainnet.block-engine.jito.wtf/api/v1/transactions'],
    ['jito-ny', 'https://ny.mainnet.block-engine.jito.wtf/api/v1/transactions'],
  ]);
  for (const u of DEFAULT_RELAYS) assert.deepEqual([u.relay, u.only, u.rps, u.methodRps, u.burst], [true, ['sendTransaction'], 0.9, 0.9, 1]);
  assert.ok(DEFAULT_RELAYS.every(r => DEFAULT_UPSTREAMS.includes(r)));
});

test('skipPreflight: relays race with the others and the first signature wins; a relay gets only the encoding', async () => {
  const reg = await fakeRpc(async () => { await sleep(400); return { result: 'from-regular' }; });
  const jito = await fakeRpc(() => ({ result: 'from-relay' }));
  const p = new Pool([up('reg', reg.url), relay('jito', jito.url)]);
  assert.deepEqual(await p.broadcast('sendTransaction', ['tx', { ...SITE, skipPreflight: true }]), { result: 'from-relay' });
  assert.deepEqual(jito.bodies.map(params), [['tx', { encoding: 'base64' }]]);
  await until(() => reg.calls.length === 1);
  assert.deepEqual(reg.bodies[0].params, ['tx', { ...SITE, skipPreflight: true }], 'a regular upstream gets the call as sent');
  reg.close(); jito.close();
});

test('a signature from a regular upstream hands the transaction to the relays, without waiting for them', async () => {
  const order = [];
  let relayDone = false;
  const reg = await fakeRpc(async () => { await sleep(100); order.push('regular answered'); return { result: 'sig' }; });
  const jito = await fakeRpc(async () => { order.push('relay got it'); await sleep(1500); relayDone = true; return { result: 'sig' }; });
  const p = new Pool([up('reg', reg.url), relay('jito', jito.url)]);
  assert.deepEqual(await p.broadcast('sendTransaction', ['tx', SITE]), { result: 'sig' });
  assert.equal(relayDone, false, 'answered before the relay did');
  assert.equal(await until(() => jito.calls.length === 1), true);
  assert.deepEqual(order, ['regular answered', 'relay got it'], 'the relay only after the simulation passed');
  assert.deepEqual(jito.bodies[0].params, ['tx', { encoding: 'base64' }], 'no preflightCommitment or maxRetries');
  const st = p.status().find(u => u.name === 'jito');
  assert.deepEqual([st.relay, st.relayed, st.lastResort], [true, 1, 0]);
  reg.close(); jito.close();
});

test('a real RPC error from a regular upstream is final; the relay never sees the transaction', async () => {
  const reg = await fakeRpc(() => ({ error: { code: -32002, message: 'Transaction simulation failed: Attempt to debit an account but found no record of a prior credit.' } }));
  const jito = await fakeRpc(() => ({ result: 'sig' }));
  const p = new Pool([up('reg', reg.url), relay('jito', jito.url)]);
  const out = await p.broadcast('sendTransaction', ['tx', SITE]);
  assert.equal(out.error.code, -32002);
  await sleep(300);
  assert.equal(jito.calls.length, 0);
  reg.close(); jito.close();
});

test('every regular upstream failing without a verdict makes the relays the last resort', async () => {
  const down = await fakeRpc(() => ({ status: 502, body: '<html>' }));
  const limited = await fakeRpc(() => ({ status: 429, body: { error: { code: 429, message: 'Too many requests' } } }));
  const jito = await fakeRpc(() => ({ result: 'from-relay' }));
  const p = new Pool([up('down', down.url), up('limited', limited.url), relay('jito', jito.url)]);
  assert.deepEqual(await p.broadcast('sendTransaction', ['tx']), { result: 'from-relay' });
  assert.deepEqual(jito.bodies[0].params, ['tx'], 'no encoding given, none passed on');
  assert.deepEqual([down.calls.length, limited.calls.length], [1, 1]);
  const st = p.status().find(u => u.name === 'jito');
  assert.deepEqual([st.relayed, st.lastResort, st.ok], [0, 1, 1]);
  down.close(); limited.close(); jito.close();
});

test('as the last resort, a relay without a token is skipped and the regular errors come back', async () => {
  const down = await fakeRpc(() => ({ status: 502, body: '<html>' }));
  const jito = await fakeRpc(() => ({ result: 'from-relay' }));
  const p = new Pool([up('down', down.url), relay('jito', jito.url)]);
  p.upstreams[1].all.tokens = 0;   // spent by a send a moment ago
  p.upstreams[1].all.rate = 0.0001;
  const out = await p.broadcast('sendTransaction', ['tx']);
  assert.match(out.error.message, /down HTTP 502/);
  assert.equal(jito.calls.length, 0);
  assert.equal(p.status().find(u => u.name === 'jito').lastResort, 0);
  down.close(); jito.close();
});

test('with every upstream busy and the relay out of tokens, the send fails as busy', async () => {
  const reg = await fakeRpc(() => ({ result: 'sig' }));
  const jito = await fakeRpc(() => ({ result: 'sig' }));
  const p = new Pool([up('reg', reg.url), relay('jito', jito.url)]);
  p.upstreams[0].coolUntil.set('*', Date.now() + 60_000);
  p.upstreams[1].coolUntil.set('*', Date.now() + 60_000);
  await assert.rejects(p.broadcast('sendTransaction', ['tx'], { maxWaitMs: 30 }), BusyError);
  assert.equal(reg.calls.length + jito.calls.length, 0);
  reg.close(); jito.close();
});

test('a second send inside a second skips the relay instead of waiting for its token', async () => {
  const reg = await fakeRpc(async () => { await sleep(50); return { result: 'sig' }; });
  const jito = await fakeRpc(() => ({ result: 'sig' }));
  const p = new Pool([up('reg', reg.url), relay('jito', jito.url)]);
  for (let i = 0; i < 2; i++) assert.deepEqual(await p.broadcast('sendTransaction', ['tx', { encoding: 'base58', skipPreflight: true }]), { result: 'sig' });
  assert.equal(reg.calls.length, 2);
  await sleep(1500);   // a relay that waited for its token would have sent by now
  assert.equal(jito.calls.length, 1);
  reg.close(); jito.close();
});

test('a relay is never used by call', async () => {
  const jito = await fakeRpc(() => ({ result: 'sig' }));
  const only = new Pool([relay('jito', jito.url)]);
  assert.match((await only.call('sendTransaction', ['tx'])).error.message, /no free upstream serves sendTransaction/);
  assert.match((await only.call('getSlot', [])).error.message, /no free upstream serves getSlot/);
  const reg = await fakeRpc(() => ({ result: 7 }));
  const both = new Pool([relay('jito', jito.url), up('reg', reg.url)]);
  assert.equal(both.candidates('sendTransaction', new Set()).some(u => u.relay), false);
  assert.deepEqual(await both.call('getSlot', []), { result: 7 });
  assert.equal(jito.calls.length, 0);
  reg.close(); jito.close();
});

test('a relay 429 sets its cooldown from "Retry after <n>ms": 2 s without it, at most 30 s', async () => {
  assert.equal(relayCooldown('Rate limit exceeded. Limit: 1 per second for txn requests. Back-off triggered: Retry after 1860ms'), 1860);
  assert.equal(relayCooldown('Too many requests'), 2000);
  assert.equal(relayCooldown(''), 2000);
  assert.equal(relayCooldown('Retry after 99999ms'), 30_000);
  const msgs = ['Rate limit exceeded. Limit: 1 per second for txn requests. Back-off triggered: Retry after 3824ms', 'slow down'];
  for (const message of msgs) {
    const jito = await fakeRpc(() => ({ status: 429, body: { jsonrpc: '2.0', id: 1, error: { code: -32097, message } } }));
    const p = new Pool([relay('jito', jito.url)]), u = p.upstreams[0];
    const t = Date.now(), out = await p.broadcast('sendTransaction', ['tx', { skipPreflight: true }]);
    assert.equal(out.error.code, -32429);
    const left = u.coolUntil.get('*') - t, want = message === 'slow down' ? 2000 : 3824;
    assert.ok(left >= want && left < want + 1000, `cooling ${left} ms`);
    assert.equal(u.stats.limited, 1);
    jito.close();
  }
  // A non-JSON 429 body still carries the wait.
  const text = await fakeRpc(() => ({ status: 429, body: 'Retry after 1500ms' }));
  const p = new Pool([relay('jito', text.url)]), t = Date.now();
  await p.broadcast('sendTransaction', ['tx', { skipPreflight: true }]);
  assert.ok(p.upstreams[0].coolUntil.get('*') - t >= 1500);
  text.close();
});

test('upstreams.json: "jito": false and replaceDefaults remove the relays; relay entries are validated', () => {
  const dir = tmp(), f = join(dir, 'upstreams.json');
  const names = () => loadUpstreams(dir).http.map(u => u.name);
  assert.deepEqual(names(), ['solana', 'publicnode', 'jito-slc', 'jito-ny']);
  writeFileSync(f, JSON.stringify({ jito: false }));
  assert.deepEqual(names(), ['solana', 'publicnode']);
  writeFileSync(f, JSON.stringify({ jito: true, http: [{ name: 'myrelay', url: 'https://relay.example.com/api/v1/transactions', rps: 1, relay: true }] }));
  assert.deepEqual(names(), ['solana', 'publicnode', 'jito-slc', 'jito-ny', 'myrelay']);
  assert.deepEqual(loadUpstreams(dir).http.at(-1), { name: 'myrelay', url: 'https://relay.example.com/api/v1/transactions', rps: 1, relay: true, only: ['sendTransaction'], history: false, methodRps: 1, burst: 1 });
  writeFileSync(f, JSON.stringify({ replaceDefaults: true, http: [{ name: 'mine', url: 'http://127.0.0.1:1', rps: 5 }] }));
  assert.deepEqual(names(), ['mine']);
  assert.throws(() => validateConfig({ http: [{ name: 'r', url: 'https://x.example', rps: 1, relay: 'yes' }] }), /http\[0\]\.relay \(r\) must be true or false/);
  assert.throws(() => validateConfig({ http: [{ name: 'r', url: 'https://x.example', rps: 1, relay: true, only: ['getSlot'] }] }), /only \(r\) of a relay can only be \["sendTransaction"\]/);
  assert.throws(() => validateConfig({ jito: 'no' }), /jito must be true or false/);
  assert.doesNotThrow(() => validateConfig({ http: [{ name: 'r', url: 'https://x.example', rps: 1, relay: true, only: ['sendTransaction'] }] }));
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('check asks each relay for its tip accounts, one line each, and never sends', async () => {
  const jito = await fakeRpc(m => (m.method === 'getTipAccounts' ? { result: ['T1', 'T2', 'T3'] } : { error: { code: -32601, message: 'no' } }));
  const lines = [];
  const code = await runCheck({ http: [relay('jito-a', `${jito.url}/api/v1/transactions`), relay('jito-b', 'http://127.0.0.1:9/api/v1/transactions')], ws: [], port: 9, dataDir: tmp(), timeoutMs: 1500, print: t => lines.push(t) });
  const text = lines.join('\n');
  assert.match(text, /^PASS  relay jito-a: reachable in \d+ ms, 3 tip accounts$/m);
  assert.match(text, /^WARN  relay jito-b: not reachable: /m);
  assert.equal(code, 0, 'an unreachable relay is a warning, sends still work without it');
  assert.deepEqual(jito.calls, ['getTipAccounts']);
  assert.equal(/getSlot|dns jito/.test(text), false);
  jito.close();
});
