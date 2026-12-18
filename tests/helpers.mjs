// Shared offline fakes for the tests: a JSON-RPC upstream, a chain with a socket we can cut, a client.
import http from 'node:http';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { WebSocketServer } from 'ws';

export const sleep = ms => new Promise(r => setTimeout(r, ms));
// Polls f (sync or async) until it gives a truthy value or ms pass, and returns the value it last saw. It does not ask
// again at the end: a second look can read different state than the one that ended the wait.
export const until = async (f, ms = 3000) => {
  const t = Date.now();
  let v;
  while (!(v = await f()) && Date.now() - t < ms) await sleep(20);
  return v;
};
export const up = (name, url, history = true) => ({ name, url, rps: 1000, methodRps: 1000, burst: 1000, history });
export const tmp = () => mkdtempSync(join(tmpdir(), 'homerpc-'));
export const old = () => Math.floor(Date.now() / 1000) - 3600;

export async function fakeRpc(handler) {
  const calls = [], bodies = [];
  const srv = http.createServer((req, res) => {
    let b = '';
    req.on('data', c => { b += c; });
    req.on('end', async () => {
      const m = JSON.parse(b);
      calls.push(m.method);
      bodies.push(m);
      const out = await handler(m, req);
      res.writeHead(out.status || 200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(out.status ? out.body : { jsonrpc: '2.0', id: m.id, ...out }));
    });
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${srv.address().port}`, calls, bodies, close: () => srv.close() };
}

// A fake chain with a socket we can cut, to prove the repair path end to end.
// ackDelay: ms before the upstream answers a subscribe. reject(m): an error object to refuse that subscribe with.
// nullFirst: { sig: n } answers getTransaction null n times first. onFrame(ws, m): extra frames after an ack.
// autoSlot: right after acking a slotSubscribe, send one slot far ahead of every row, as a live endpoint would.
export async function fakeChain({ ackDelay = 0, reject = () => null, nullFirst = {}, onFrame = null, autoSlot = true, sameIds = false } = {}) {
  const txs = [], nulls = { ...nullFirst }, wsLog = [];
  const rpc = await fakeRpc(m => {
    if (m.method === 'getSignaturesForAddress') {
      const o = m.params[1] || {}, rows = [...txs].reverse();
      const end = o.until ? rows.findIndex(r => r.signature === o.until) : rows.length;
      const from = o.before ? rows.findIndex(r => r.signature === o.before) + 1 : 0;
      return { result: rows.slice(0, end < 0 ? rows.length : end).slice(from, from + (o.limit || 1000)) };
    }
    if (m.method === 'getTransaction') {
      const t = txs.find(x => x.signature === m.params[0]);
      if (t && nulls[t.signature] > 0) { nulls[t.signature]--; return { result: null }; }
      return { result: t ? { slot: t.slot, blockTime: t.blockTime, meta: { err: t.err, logMessages: [`log ${t.signature}`] }, transaction: { signatures: [t.signature] } } : null };
    }
    if (m.method === 'getSlot') return { result: 1234 };
    return { result: null };
  });
  const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' });
  await new Promise(r => wss.once('listening', r));
  let subId = 100;
  const live = new Map();   // upstream id -> { ws, method, params }
  let connections = 0;
  wss.on('connection', ws => {
    const conn = ++connections;
    ws.on('message', raw => {
      const m = JSON.parse(raw);
      wsLog.push(m.method);
      setTimeout(() => {
        if (ws.readyState !== 1) return;
        if (/Unsubscribe$/.test(m.method)) { live.delete(m.params[0]); return ws.send(JSON.stringify({ jsonrpc: '2.0', id: m.id, result: true })); }
        if (!/Subscribe$/.test(m.method)) return ws.send(JSON.stringify({ jsonrpc: '2.0', id: m.id, result: null }));
        const err = reject(m, conn);
        if (err) return ws.send(JSON.stringify({ jsonrpc: '2.0', id: m.id, error: err }));
        // sameIds: like Solana, identical subscriptions on one connection share an id, defaults included.
        const what = JSON.stringify([m.method, m.params?.[0], { commitment: 'finalized', ...m.params?.[1] }]);
        const same = sameIds && [...live].find(([, l]) => l.ws === ws && l.what === what);
        const id = same ? same[0] : subId++;
        live.set(id, { ws, method: m.method, params: m.params, what });
        ws.send(JSON.stringify({ jsonrpc: '2.0', id: m.id, result: id }));
        if (autoSlot && m.method === 'slotSubscribe') ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'slotNotification', params: { subscription: id, result: { slot: txs.length + 1_000_000, parent: 0, root: 0 } } }));
        onFrame?.(ws, m, id);
      }, ackDelay);
    });
  });
  // Every live logs subscription gets the notification, like a mentions filter that matches everything.
  const add = (signature, { stream = true, err = null } = {}) => {
    const t = { signature, slot: txs.length + 1, blockTime: Math.floor(Date.now() / 1000) - 3600, err };
    txs.push(t);
    if (stream) for (const [id, l] of live) if (l.method === 'logsSubscribe' && l.ws.readyState === 1) l.ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'logsNotification', params: { subscription: id, result: { context: { slot: t.slot }, value: { signature, err, logs: [] } } } }));
    return t;
  };
  const slot = n => { for (const [id, l] of live) if (l.method === 'slotSubscribe' && l.ws.readyState === 1) l.ws.send(JSON.stringify({ jsonrpc: '2.0', method: 'slotNotification', params: { subscription: id, result: { slot: n, parent: n - 1, root: n - 32 } } })); };
  return {
    rpc, add, slot, live, wsLog, txs, connections: () => connections, url: `ws://127.0.0.1:${wss.address().port}`, wss,
    cut: () => { live.clear(); for (const c of wss.clients) c.terminate(); },
    sockets: () => wss.clients.size,
    close: () => { for (const c of wss.clients) c.terminate(); wss.close(); rpc.close(); },
  };
}

export function connect(port) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}`), got = [], acks = new Map();
  ws.onmessage = e => { const m = JSON.parse(e.data); if (m.id != null) acks.get(m.id)?.(m); else got.push(m); };
  const send = (id, method, params) => new Promise(r => { acks.set(id, r); ws.send(JSON.stringify({ jsonrpc: '2.0', id, method, params })); });
  return new Promise(r => { ws.onopen = () => r({ ws, got, send }); });
}

// Logs subscriptions of live clients only, leaving out homerpc's own heartbeat.
export const logsLive = c => [...c.live.values()].filter(l => l.method === 'logsSubscribe').length;
