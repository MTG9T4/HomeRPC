// Loopback only. Use a fresh subdirectory so no local configuration or existing cache is loaded.
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { start } from '../src/server.mjs';
import { TRACK_CFG } from '../src/tracker.mjs';
import { fakeRpc, sleep, up } from '../tests/helpers.mjs';

if (!process.env.HOMERPC_DATA || !process.env.HOMERPC_PORT || Number(process.env.HOMERPC_PORT) === 8899) {
  throw new Error('Set HOMERPC_DATA to a scratch directory and HOMERPC_PORT to a non-default port');
}
const dir = mkdtempSync(join(process.env.HOMERPC_DATA, 'http-bench-'));
const upstream = await fakeRpc(async ({ params: [sig] }) => {
  await sleep(30);
  return { result: { version: 0, slot: 1, blockTime: 1, transaction: { signatures: [sig] },
    meta: { err: null, logMessages: Array.from({ length: 50 }, (_, i) => 'Program log ' + i + ' ' + sig.repeat(24)) } } };
});
const configs = [TRACK_CFG, { maxSupportedTransactionVersion: 1, commitment: 'confirmed' },
  { commitment: 'confirmed', maxSupportedTransactionVersion: 1 }];
let server;
try {
  server = await start({ port: 0, dataDir: dir, wsUrl: 'ws://127.0.0.1:9', upstreams: [up('fixture', upstream.url)] });
  const read = async (wave, i) => {
    const id = wave * 30 + i, sig = 'trade' + (wave * 6 + i % 6);
    const response = await fetch('http://127.0.0.1:' + server.port, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id, method: 'getTransaction', params: [sig, configs[Math.floor(i / 6) % 3]] }),
    });
    const reply = await response.json();
    if (!response.ok || reply.id !== id || reply.result?.transaction.signatures[0] !== sig) throw new Error('wrong response for ' + id);
  };
  for (const stage of ['cold', 'warm']) {
    const before = upstream.calls.length, puts = server.cache.puts, time = performance.now();
    for (let w = 0; w < 10; w++) await Promise.all(Array.from({ length: 30 }, (_, i) => read(w, i)));
    console.log(stage, { correct: 300, sends: upstream.calls.length - before, writes: server.cache.puts - puts,
      ms: Math.round(performance.now() - time) });
  }
} finally {
  await server?.stop();
  upstream.close();
  rmSync(dir, { recursive: true, force: true });
}
