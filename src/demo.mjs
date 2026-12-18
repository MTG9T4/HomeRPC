// `homerpc demo`: a short live proof anyone can run. It starts the real server on a spare port with an empty temporary
// folder, so nothing is saved from before, and compares it with Solana's public endpoint asked directly. About 4 reads.
// It needs no wallet, key or config, and does not touch a HomeRPC that is already on. It prints no local paths.
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { hint } from './paths.mjs';
import { start } from './server.mjs';
import { SAMPLE } from './overflow.mjs';

const DIRECT = 'https://api.mainnet-beta.solana.com';
const NEAR_SLOTS = 10;   // two honest servers can be a few slots apart
// Well-known public programs and tokens, so anyone can look them up.
export const ACCOUNTS = ['11111111111111111111111111111111', 'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA', 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb',
  'ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL', 'ComputeBudget111111111111111111111111111111', 'Vote111111111111111111111111111111111111111',
  'Stake11111111111111111111111111111111111111', 'So11111111111111111111111111111111111111112', 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v',
  'SysvarRent111111111111111111111111111111111', '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P', 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA'];

const sleep = ms => new Promise(r => setTimeout(r, ms));
async function call(url, method, params = []) {
  const t = performance.now();
  const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }), signal: AbortSignal.timeout(20_000) });
  const body = await res.json();
  if (body.error) throw new Error(`${method}: ${body.error.message}`);
  return { result: body.result, ms: performance.now() - t };
}
const ms = n => (n < 10 ? n.toFixed(1) : Math.round(n)) + ' ms';

function liveSlots(url, count, timeoutMs) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url), slots = [];
    const end = (f, v) => { clearTimeout(timer); ws.close(); f(v); };
    const timer = setTimeout(() => end(reject, new Error('no live slots arrived')), timeoutMs);
    ws.onopen = () => ws.send(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'slotSubscribe' }));
    ws.onerror = () => end(reject, new Error('the live connection failed'));
    ws.onmessage = e => {
      const slot = JSON.parse(e.data).params?.result?.slot;
      if (slot !== undefined) slots.push(slot);
      if (slots.length === count) end(resolve, slots);
    };
  });
}

// Returns true when every check passed. options reach start(), for tests with a fake chain.
export async function runDemo({ signature = SAMPLE, direct = DIRECT, options = {}, accounts = ACCOUNTS, pauseMs = 0, slotCount = 5, timeoutMs = 20_000, color = false, print = console.log } = {}) {
  if (!/^[1-9A-HJ-NP-Za-km-z]{64,88}$/.test(signature)) throw new Error('that is not a transaction signature. Copy one from any Solana explorer');
  const paint = (code, t) => (color ? `\x1b[${code}m${t}\x1b[0m` : t);
  const dir = mkdtempSync(join(tmpdir(), 'homerpc-demo-'));
  let server, passed = 0, total = 0;
  const step = async (title, f) => {
    total++;
    print('\n' + paint(1, `${total}. ${title}`));
    let ok = false, text;
    try { [ok, text] = await f(); } catch (e) { text = e.message; }
    print(`   ${ok ? paint(32, 'PASS') : paint(31, 'FAIL')}  ${text}`);
    if (ok) passed++;
    await sleep(pauseMs);
  };
  try {
    server = await start({ port: 0, dataDir: dir, ...options });
    const home = `http://127.0.0.1:${server.port}`;
    // Every request HomeRPC makes to the outside, whether or not it was answered.
    const sent = () => server.pool.status().reduce((n, u) => n + u.ok + u.limited + u.failed, 0);
    print(paint('1;38;5;202', 'HomeRPC demo') + '  live on Solana mainnet, from this computer');
    print('No wallet, no key and no sign-up. It only reads public data.');

    await step('Is this the real Solana? Ask HomeRPC and Solana at the same moment.', async () => {
      const ask = url => call(url, 'getSlot', [{ commitment: 'confirmed' }]);
      const [a, b] = await Promise.all([ask(home), ask(direct)]), apart = Math.abs(a.result - b.result);
      print(`   HomeRPC  block slot ${a.result}`);
      print(`   Solana   block slot ${b.result}`);
      return [apart <= NEAR_SLOTS, apart === 0 ? 'the same slot' : `${apart} ${apart === 1 ? 'slot' : 'slots'} apart. Solana makes about 2 to 3 a second`];
    });

    await step('Is it live? Watch new slots arrive.', async () => {
      const slots = await liveSlots(home.replace('http', 'ws'), slotCount, timeoutMs);
      print(`   ${slots.join('  ')}`);
      return [slots.at(-1) > slots[0], `${slots.length} live updates over a WebSocket`];
    });

    await step('Does it save work? Read one transaction four times.', async () => {
      const before = sent(), times = [];
      for (let i = 0; i < 4; i++) {
        const r = await call(home, 'getTransaction', [signature, { encoding: 'json', commitment: 'finalized', maxSupportedTransactionVersion: 1 }]);
        if (r.result?.transaction?.signatures?.[0] !== signature) throw new Error('the transaction was not found. Check the signature');
        times.push(r.ms);
      }
      const calls = sent() - before, rest = Math.max(...times.slice(1));
      print(`   explorer.solana.com/tx/${signature}`);
      print(`   1st read  ${ms(times[0])}, fetched from Solana`);
      print(`   2nd to 4th  ${ms(rest)} or less, from this computer`);
      if (calls > 1) return [false, `${calls} calls to Solana. A transaction under a minute old is not saved yet, so try an older one`];
      return [true, '4 reads, 1 call to Solana'];
    });

    await step(`Does it group work? Ask for ${accounts.length} accounts at once.`, async () => {
      const before = sent(), t = performance.now();
      const found = await Promise.all(accounts.map(a => call(home, 'getAccountInfo', [a, { encoding: 'base64', commitment: 'confirmed', dataSlice: { offset: 0, length: 0 } }])));
      const took = performance.now() - t, calls = sent() - before;
      if (found.some(f => !f.result?.value)) throw new Error('an account was missing from the answer');
      return [calls < accounts.length, `${accounts.length} answers in ${ms(took)}, ${calls} ${calls === 1 ? 'call' : 'calls'} to Solana`];
    });

    print(`\n${paint(1, `${passed} of ${total} checks passed`)}. HomeRPC made ${sent()} calls to Solana in all.`);
    print('Do not trust a screenshot. Get it, read the code and run it yourself:');
    print('   github.com/MTG9T4/HomeRPC');
    print(hint('Use your own transaction:  node homerpc.mjs demo <signature>'));
    return passed === total;
  } finally {
    await server?.stop();
    rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  }
}
