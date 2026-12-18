// Overflow to the fallback: a tunnel caller gets HTTP 503 whenever homerpc itself could not answer (busy, no upstream
// answered, a method it lacks, an internal error, a holder failure), so the remote gateway asks its paid endpoint.
// Local callers keep their answers. Fake upstreams only.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import WebSocket from 'ws';
import { start } from '../src/server.mjs';
import { validateConfig, loadUpstreams } from '../src/upstreams.mjs';
import { fakeRpc, up, tmp, sleep, until } from './helpers.mjs';

const TOKEN = 'o'.repeat(43), HOST = 'rpc.example.com';
const freePort = () => new Promise(r => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });

// upstreams: the list start() runs with; file: extra upstreams.json fields; opts: more start() options.
async function boot(upstreams, { file = null, ...opts } = {}) {
  const dir = tmp(), lines = [];
  writeFileSync(join(dir, 'tunnel.json'), JSON.stringify({ host: HOST, token: TOKEN }));
  if (file) writeFileSync(join(dir, 'upstreams.json'), JSON.stringify(file));
  const s = await start({ port: 0, upstreams, wsUrl: 'ws://127.0.0.1:9', dataDir: dir, log: t => lines.push(t), ...opts });
  const post = (body, tunnel) => new Promise(resolve => {
    const t0 = Date.now();
    const headers = tunnel ? { host: HOST, 'cf-ray': 'x', 'content-type': 'application/json' } : { host: '127.0.0.1', 'content-type': 'application/json' };
    const req = http.request({ host: '127.0.0.1', port: s.port, path: tunnel ? `/t/${TOKEN}` : '/', method: 'POST', headers }, res => {
      let b = ''; res.on('data', x => { b += x; }); res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(b), ms: Date.now() - t0 }));
    });
    req.end(JSON.stringify(body));
  });
  const rpc = (method, params, tunnel) => post({ jsonrpc: '2.0', id: 1, method, params }, tunnel);
  const status = async () => (await fetch(`http://127.0.0.1:${s.port}/status`)).json();
  return { s, post, rpc, status, lines, done: async () => { await s.stop(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); } };
}
// One token per method, refilled about once in 1,000 s: the second call of a method finds no slot.
const tight = url => ({ name: 'a', url, rps: 1000, methodRps: 0.001, burst: 1, history: true });

test('busy: 503 through the tunnel after about tunnelWaitMs, 429 locally after the pool\'s own wait', { timeout: 30_000 }, async () => {
  const a = await fakeRpc(() => ({ result: 1 }));
  const b = await boot([tight(a.url)], { tunnelWaitMs: 300, poolOptions: { maxWaitMs: 3_000 } });
  assert.equal((await b.rpc('getBalance', ['first'], true)).status, 200, 'the one token');
  const t = await b.rpc('getBalance', ['second'], true);
  assert.equal(t.status, 503);
  assert.equal(t.body.error.code, -32429);
  assert.ok(t.ms >= 250 && t.ms < 2_500, `tunnel caller waited ${t.ms} ms`);
  const l = await b.rpc('getBalance', ['third'], false);
  assert.equal(l.status, 429);
  assert.ok(l.ms >= 2_900, `local caller waited ${l.ms} ms, the pool's 3 s`);
  const st = await b.status();
  assert.equal(st.handedBack.busy, 1);
  assert.deepEqual(st.handedBack.methods, { getBalance: 1 });
  await b.done(); a.close();
});

test('a call that has its slot is not cut by the tunnel wait', async () => {
  const a = await fakeRpc(async () => { await sleep(1_200); return { result: 'late' }; });
  const b = await boot([up('a', a.url)], { tunnelWaitMs: 100 });
  const r = await b.rpc('getBalance', ['x'], true);
  assert.equal(r.status, 200);
  assert.equal(r.body.result, 'late');
  await b.done(); a.close();
});

test('no upstream answered: unreachable, HTTP 502 and a refusal are 503 through the tunnel and 200 locally', async () => {
  const dead = `http://127.0.0.1:${await freePort()}`;
  const bad = await fakeRpc(() => ({ status: 502, body: '<html>bad gateway</html>' }));
  const refuses = await fakeRpc(() => ({ status: 403, body: { jsonrpc: '2.0', id: 1, error: { code: -32052, message: 'This method is not available on the free plan' } } }));
  for (const [name, url] of [['unreachable', dead], ['502', bad.url], ['refused', refuses.url]]) {
    for (const tunnel of [true, false]) {
      const b = await boot([up('a', url)]);
      const r = await b.rpc('getBalance', ['x'], tunnel);
      assert.equal(r.status, tunnel ? 503 : 200, `${name} ${tunnel ? 'tunnel' : 'local'}`);
      assert.ok(r.body.error, name);
      if (tunnel) assert.equal((await b.status()).handedBack.noAnswer, 1, name);
      await b.done();
    }
  }
  assert.equal(refuses.calls.length, 2, 'the refusal text came from the upstream itself');
  bad.close(); refuses.close();
});

test('a real upstream error and homerpc\'s own parameter error are 200 both ways; a method homerpc lacks is 503', async () => {
  const a = await fakeRpc(m => (m.method === 'getBalance' ? { error: { code: -32602, message: 'Invalid param: WrongSize' } } : { result: 1 }));
  const b = await boot([up('a', a.url)]);
  for (const tunnel of [true, false]) {
    const real = await b.rpc('getBalance', ['x'], tunnel);
    assert.equal(real.status, 200);
    assert.equal(real.body.error.message, 'Invalid param: WrongSize');
    const own = await b.rpc('getTokenLargestAccounts', ['not a mint'], tunnel);
    assert.equal(own.status, 200);
    assert.equal(own.body.error.code, -32602);
    const bad = await b.post({ jsonrpc: '2.0', id: 1 }, tunnel);
    assert.equal(bad.status, 200, 'an invalid request');
  }
  const notHere = await b.rpc('getTokenAccounts', { owner: 'x' }, true);
  assert.equal(notHere.status, 503);
  assert.match(notHere.body.error.message, /needs a DAS index/);
  assert.equal((await b.rpc('getTokenAccounts', { owner: 'x' }, false)).status, 200);
  const st = await b.status();
  assert.equal(st.handedBack.notHere, 1);
  assert.equal(st.handedBack.noAnswer, 0);
  await b.done(); a.close();
});

test('a batch with one such answer goes back whole; an internal error is handed back too', async () => {
  const a = await fakeRpc(() => ({ result: 7 }));
  const b = await boot([up('a', a.url)]);
  const call = (id, method, params = []) => ({ jsonrpc: '2.0', id, method, params });
  const r = await b.post([call(1, 'getSlot'), call(2, 'getTokenAccounts', [{ owner: 'x' }])], true);
  assert.equal(r.status, 503);
  assert.equal(r.body[0].result, 7);
  assert.match(r.body[1].error.message, /DAS/);
  assert.equal((await b.post([call(1, 'getSlot'), call(2, 'getSlot')], true)).status, 200);
  const real = b.s.gateway.rpc.bind(b.s.gateway);
  b.s.gateway.rpc = (m, ...x) => (m === 'getHealth' ? Promise.reject(new Error('boom')) : real(m, ...x));
  const boom = await b.rpc('getHealth', [], true);
  assert.equal(boom.status, 503);
  assert.deepEqual(boom.body.error, { code: -32603, message: 'homerpc: boom' });
  assert.equal((await b.rpc('getHealth', [], false)).status, 200);
  const st = await b.status();
  assert.deepEqual([st.handedBack.notHere, st.handedBack.internal], [1, 1]);
  assert.deepEqual(st.handedBack.methods, { getTokenAccounts: 1, getHealth: 1 });
  await b.done(); a.close();
});

test('sendTransaction: every upstream busy is 503 through the tunnel; a simulation failure is 200', async () => {
  const a = await fakeRpc(m => (m.params[0] === 'bad' ? { error: { code: -32002, message: 'Transaction simulation failed: Blockhash not found' } } : { result: 'sig' }));
  const b = await boot([tight(a.url)], { tunnelWaitMs: 100 });
  const fail = await b.rpc('sendTransaction', ['bad', { encoding: 'base64' }], true);
  assert.equal(fail.status, 200);
  assert.equal(fail.body.error.code, -32002);
  const busy = await b.rpc('sendTransaction', ['good', { encoding: 'base64' }], true);
  assert.equal(busy.status, 503, 'the only token is spent');
  assert.equal(busy.body.error.code, -32429);
  assert.equal((await b.status()).handedBack.busy, 1);
  await b.done(); a.close();
});

test('a send that no upstream answered is 503 through the tunnel', async () => {
  const bad = await fakeRpc(() => ({ status: 502, body: 'x' }));
  const b = await boot([up('a', bad.url)]);
  const r = await b.rpc('sendTransaction', ['tx'], true);
  assert.equal(r.status, 503);
  assert.match(r.body.error.message, /a HTTP 502/);
  await b.done(); bad.close();
});

test('over a tunnel socket a call keeps its error: there is no fallback there', async () => {
  const a = await fakeRpc(() => ({ result: 1 }));
  const b = await boot([up('a', a.url)]);
  const w = new WebSocket(`ws://127.0.0.1:${b.s.port}/t/${TOKEN}`, { headers: { host: HOST, 'cf-ray': 'x' } });
  const reply = await new Promise((resolve, reject) => {
    w.on('open', () => w.send(JSON.stringify({ jsonrpc: '2.0', id: 3, method: 'getTokenAccounts', params: { owner: 'x' } })));
    w.on('message', d => resolve(JSON.parse(d)));
    w.on('error', reject);
  });
  w.close();
  assert.equal(reply.id, 3);
  assert.match(reply.error.message, /needs a DAS index/);
  assert.equal((await b.status()).handedBack.notHere, 0, 'a socket call is not handed anywhere');
  await b.done(); a.close();
});

test('tunnelWaitMs from upstreams.json: validated, and 0 hands back at once', async () => {
  assert.throws(() => validateConfig({ tunnelWaitMs: -1 }), /tunnelWaitMs must be a whole number of milliseconds from 0 to 60000/);
  assert.throws(() => validateConfig({ tunnelWaitMs: 60_001 }), /tunnelWaitMs/);
  assert.throws(() => validateConfig({ tunnelWaitMs: 1.5 }), /tunnelWaitMs/);
  assert.doesNotThrow(() => validateConfig({ tunnelWaitMs: 0 }));
  const a = await fakeRpc(() => ({ result: 1 }));
  const b = await boot([tight(a.url)], { file: { tunnelWaitMs: 0 }, tunnelWaitMs: 5_000 });
  await b.rpc('getBalance', ['first'], true);
  const r = await b.rpc('getBalance', ['second'], true);
  assert.equal(r.status, 503);
  assert.ok(r.ms < 1_500, `handed back in ${r.ms} ms, the file's 0 over the start option's 5 s`);
  await b.done(); a.close();
  const dir = tmp();
  assert.equal(loadUpstreams(dir).tunnelWaitMs, undefined, 'without a file the server default of 2 s applies');
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});

test('a tunnel call that joins a local call shares its wait; a local call that joins a tunnel call keeps its own', { timeout: 30_000 }, async () => {
  const a = await fakeRpc(() => ({ result: 'ok' }));
  const b = await boot([tight(a.url)], { tunnelWaitMs: 200, poolOptions: { maxWaitMs: 2_500 } });
  await b.rpc('getBalance', ['spent'], true);   // the one token
  // Free the token a second from now, so a caller that waits long enough is served.
  setTimeout(() => { b.s.pool.upstreams[0].bucket('getBalance').tokens = 1; }, 1_000);
  const [tunnel, local] = await Promise.all([b.rpc('getBalance', ['same'], true), sleep(20).then(() => b.rpc('getBalance', ['same'], false))]);
  assert.equal(tunnel.status, 503, 'the tunnel call gave up at its 200 ms');
  assert.equal(local.status, 200, 'the local call that joined it waited its own time');
  assert.equal(local.body.result, 'ok');
  // The other way round: a tunnel call that joins a local call waits as long as that call.
  b.s.pool.upstreams[0].bucket('getBalance').tokens = 0;
  setTimeout(() => { b.s.pool.upstreams[0].bucket('getBalance').tokens = 1; }, 1_000);
  const [first, joined] = await Promise.all([b.rpc('getBalance', ['other'], false), sleep(20).then(() => b.rpc('getBalance', ['other'], true))]);
  assert.equal(first.status, 200);
  assert.equal(joined.status, 200, 'served after about 1 s, past its own 200 ms');
  assert.ok(joined.ms >= 700, `joined call answered in ${joined.ms} ms`);
  await b.done(); a.close();
});

test('the minute line counts hand-backs', async () => {
  const a = await fakeRpc(() => ({ result: 1 }));
  const b = await boot([up('a', a.url)], { rateLogMs: 100 });
  await b.rpc('getTokenAccounts', { owner: 'x' }, true);
  let line;
  for (let i = 0; i < 100 && !line; i++) { await sleep(30); line = b.lines.find(l => /handed back/.test(l)); }
  assert.match(line, /1 handed back to the tunnel's fallback/);
  await b.done(); a.close();
});

test('HTTP totals include declined and overflow batch siblings, and stay separate from local calls', async t => {
  const a = await fakeRpc(() => ({ result: 7 }));
  const b = await boot([up('a', a.url)], { rateLogMs: 50 });
  t.after(async () => { await b.done(); a.close(); });
  const call = method => ({ jsonrpc: '2.0', id: 1, method, params: [] });
  await b.post([call('getAsset'), call('getSlot')], true);
  assert.ok(await until(() => b.lines.some(l => l.includes('"getAsset":1'))));
  await b.post([call('getTokenAccounts'), call('getBalance')], true);
  await b.post(call('getBalance'), true);
  await b.post(call('getAsset'), false);
  assert.deepEqual((await b.status()).tunnelHttp, { calls: 5, fallback: 4, declined: 1, siblings: 2 });
  assert.ok(await until(() => b.lines.some(l => l.includes('"notHere":1'))));
  const minutes = b.lines.filter(l => l.includes(' HTTP ')).map(l => JSON.parse(l.split(' HTTP ')[1]));
  assert.deepEqual(minutes, [
    { handed: {}, declined: { getAsset: 1 }, reasons: {}, siblings: 1 },
    { handed: { getTokenAccounts: 1 }, declined: {}, reasons: { notHere: 1 }, siblings: 1 },
  ]);
});

test('minute summaries never print arbitrary client methods or arguments', async t => {
  const a = await fakeRpc(() => ({ result: 7 }));
  const b = await boot([up('a', a.url)], { rateLogMs: 50 });
  t.after(async () => { await b.done(); a.close(); });
  b.s.gateway.rpc = async () => ({ handBack: 'noAnswer', error: { code: -32000, message: 'private-detail' } });
  await b.rpc('unlisted-client-text', ['private-argument'], true);
  assert.ok(await until(() => b.lines.some(l => l.includes('"other":1'))));
  assert.doesNotMatch(b.lines.join(' '), /unlisted-client-text|private-/);
});
