// Item 9: check, secret-url, rotate-token. Temp data folders and fake tokens only.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { writeFileSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { runCheck } from '../src/check.mjs';
import { secretUrl, rotateToken } from '../src/tunnel.mjs';
import { start } from '../src/server.mjs';
import { fakeChain, fakeRpc, up, tmp } from './helpers.mjs';

const FAKE = 'f'.repeat(43);

test('secret-url writes the URL into a pipe only, and refuses a terminal', () => {
  const dir = tmp();
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: 'rpc.example.com', token: FAKE }));
  let out = '', err = '';
  assert.equal(secretUrl({ dataDir: dir, isTTY: false, out: t => { out += t; }, err: t => { err += t; } }), 0);
  assert.equal(out, `wss://rpc.example.com/t/${FAKE}`);
  out = '';
  assert.equal(secretUrl({ dataDir: dir, isTTY: true, out: t => { out += t; }, err: t => { err += t; } }), 1);
  assert.equal(out, '');
  assert.match(err, /node homerpc\.mjs secret-url \| your-secret-manager/);
  assert.equal(err.includes(FAKE), false);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('rotate-token writes a new token, keeps the host, and never prints it', () => {
  const dir = tmp(), f = join(dir, 'tunnel.json');
  writeFileSync(f, JSON.stringify({ host: 'rpc.example.com', token: FAKE }));
  const msg = rotateToken({ dataDir: dir });
  const t = JSON.parse(readFileSync(f, 'utf8'));
  assert.equal(t.host, 'rpc.example.com');
  assert.notEqual(t.token, FAKE);
  assert.match(t.token, /^[\w-]{43}$/);
  assert.equal(msg.includes(t.token), false);
  assert.match(msg, /Restart homerpc/);
  assert.match(msg, /secret-url \| your-secret-manager/);
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  assert.throws(() => rotateToken({ dataDir: tmp() }), /no tunnel set up/);
});

test('check prints PASS, WARN and FAIL per line and fails the exit code on a FAIL', async () => {
  const c = await fakeChain(), dir = tmp(), lines = [];
  const http_ = [up('good', c.rpc.url), { ...up('blocked', 'http://blocked.example:1'), history: false }, { ...up('named', c.rpc.url.replace('127.0.0.1', 'localhost')) }];
  c.wss.on('connection', ws => ws.on('message', () => setTimeout(() => ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'slotNotification', params: { subscription: 100, result: { slot: 9 } } })), 20)));
  const resolve = async h => (h === 'blocked.example' ? '0.0.0.0' : '127.0.0.1');
  const code = await runCheck({ http: http_, ws: [c.url, 'ws://127.0.0.1:9/x?' + new URLSearchParams({ 'api-key': 'SECRET' })], port: 9, dataDir: dir, resolve, timeoutMs: 1500, print: t => lines.push(t) });
  const text = lines.join('\n');
  assert.equal(code, 1);
  assert.match(text, /^PASS  dns good: an IP address$/m);
  assert.match(text, /^PASS  getSlot good: slot 1234 in \d+ ms$/m);
  assert.match(text, /^WARN  dns blocked: answered 0\.0\.0\.0, the local DNS blocks it$/m);
  assert.match(text, /^WARN  getSlot blocked: .* \(another upstream answers\)$/m, 'good passes, so a blocked spare is a warning');
  assert.match(text, /^PASS  dns named: 127\.0\.0\.1$/m);
  assert.match(text, new RegExp(`^PASS  socket 127\\.0\\.0\\.1:${new URL(c.url).port}: first slot message in \\d+ ms$`, 'm'));
  assert.match(text, /^FAIL  socket 127\.0\.0\.1:9: /m);
  assert.match(text, /^WARN  server: off on port 9$/m);
  assert.match(text, /^PASS  tunnel: not set up$/m);
  assert.match(text, /1 FAILED, 3 warnings$/);
  assert.equal(text.includes('SECRET'), false, 'a WebSocket URL shows its host only');
  c.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('check with the server on and a tunnel: status summary, ready connections, no-token refused, token works', async () => {
  const a = await fakeRpc(() => ({ result: 4321 })), dir = tmp();
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: 'rpc.example.com', token: FAKE }));
  writeFileSync(join(dir, 'cloudflared.yml'), 'tunnel: x\n');
  const s = await start({ port: 0, upstreams: [up('a', a.url)], wsUrl: 'ws://127.0.0.1:9', dataDir: dir });
  const metrics = http.createServer((q, r) => r.end(JSON.stringify({ readyConnections: 4 })));
  await new Promise(r => metrics.listen(0, '127.0.0.1', r));
  // Stands in for Cloudflare: the same headers a tunnelled request carries.
  const tunnelRequest = (path, { body }) => new Promise(resolve => {
    const req = http.request({ host: '127.0.0.1', port: s.port, path, method: 'POST', headers: { host: 'rpc.example.com', 'cf-ray': 'x', 'content-type': 'application/json' } }, res => {
      let text = ''; res.on('data', x => { text += x; }); res.on('end', () => resolve({ status: res.statusCode, text }));
    });
    req.end(body);
  });
  const lines = [];
  const code = await runCheck({ http: [up('a', a.url)], ws: [], port: s.port, metricsPort: metrics.address().port, dataDir: dir, tunnelRequest, print: t => lines.push(t) });
  const text = lines.join('\n');
  assert.equal(code, 0, text);
  assert.match(text, /^PASS  server: pid \d+, up \d+ s, 0 subscriptions, 0 clients, cache 0 rows$/m);
  assert.match(text, /^PASS  upstream a: ok \d+, limited 0, failed 0$/m);
  assert.match(text, /^PASS  tunnel ready connections: 4$/m);
  assert.match(text, /^PASS  tunnel refuses a call without the token: HTTP 403$/m);
  assert.match(text, /^PASS  tunnel getSlot with the token: HTTP 200, slot 4321 in \d+ ms$/m);
  assert.equal(text.includes(FAKE), false);
  await s.stop(); metrics.close(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

// Auto-off work, T-2: a spare upstream the home DNS cannot resolve is a warning while another one answers.
test('check: one upstream unresolvable and another passing is WARN and exit 0; none passing is FAIL and exit 1', async () => {
  const a = await fakeRpc(() => ({ result: 99 })), dir = tmp();
  const resolve = async h => { if (h === 'gone.example') throw Object.assign(new Error('getaddrinfo ENOENT gone.example'), { code: 'ENOENT' }); return '127.0.0.1'; };
  const run = async http_ => { const lines = []; const code = await runCheck({ http: http_, ws: [], port: 9, dataDir: dir, resolve, timeoutMs: 1500, print: t => lines.push(t) }); return { code, text: lines.join('\n') }; };
  const ok = await run([{ ...up('spare', 'http://gone.example:1'), history: false }, up('good', a.url.replace('127.0.0.1', 'localhost'))]);
  assert.equal(ok.code, 0, ok.text);
  assert.match(ok.text, /^WARN  dns spare: ENOENT \(another upstream answers\)$/m);
  assert.match(ok.text, /^PASS  getSlot good: slot 99 in \d+ ms$/m);
  assert.match(ok.text, /all passed, 2 warnings$/);
  const none = await run([{ ...up('spare', 'http://gone.example:1'), history: false }, up('down', 'http://127.0.0.1:9')]);
  assert.equal(none.code, 1);
  assert.match(none.text, /^FAIL  dns spare: ENOENT$/m);
  assert.match(none.text, /^FAIL  getSlot down: /m);
  assert.match(none.text, /2 FAILED, 1 warnings$/);
  a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
