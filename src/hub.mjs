// Subscription hub. Clients share upstream subscriptions, and a dropped or lossy socket is repaired from history,
// so a client sees every landed transaction even though the free socket only delivers about 99.5% and can drop.
// Measured 2026-11-07: per-coin subscriptions held 150 s with 0 closes. Whole-program subscriptions dropped every
// ~45 s, ran ~25 s behind and caught about half, so they get their own socket and are reported as lossy.
import { hostOf } from './upstreams.mjs';

export const PROGRAMS = new Set(['6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P', 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA']);
const QUEUE_MAX = 500;
// Keep the head current first. After a truncation, spend at most one spare page per later pass on the older gap.
const PAGES = 10, PAGE = 1000;
const GAP_ATTEMPTS = 10;
const MIN_INTERVAL_MS = 2_000;
const FIRST_PAGE = 100, FIRST_PAGE_MIN = 50;
// A pass recovers at most DRAIN_MAX rows or for DRAIN_MS; the rest wait in a backlog of at most BACKLOG_MAX rows.
const DRAIN_MAX = 40, DRAIN_MS = 8_000, BACKLOG_MAX = 5_000;   // the first history page of a pass, sized per subscription   // a subscription's own sweep interval never drops below this
// Signatures already delivered, per subscription. The kept window must stay well above the PAGES * PAGE rows one pass
// can compare, or a pass would replay rows that fell out of it.
const SEEN_MAX = 60_000, SEEN_KEEP = 40_000;
// Baseline anchor. A lane's last slot counts as the slot at an ack when it is under SLOT_FRESH_MS old. Without one, the
// first slot within LATE_SLOT_MS after the ack is wound back by the time since (SLOT_MS per slot) and a margin. Without
// that either, block time with a skew allowance.
const SLOT_FRESH_MS = 5_000, LATE_SLOT_MS = 10_000, SLOT_MS = 400, LATE_SLOT_MARGIN = 2, BLOCKTIME_SKEW_SECS = 2;
// A baseline waits for a slot seen at or after the ack, so it can take the slot path, for at most this long.
const BASELINE_WAIT_MS = 1_500;
const PENDING_TRIES = 6, PENDING_MAX = 500;   // per subscription
const BACKGROUND = { priority: 'background' };
const sleep = ms => new Promise(r => setTimeout(r, ms));
const NOTIFY = { logsSubscribe: 'logsNotification', accountSubscribe: 'accountNotification', slotSubscribe: 'slotNotification', signatureSubscribe: 'signatureNotification', programSubscribe: 'programNotification', rootSubscribe: 'rootNotification' };

const mentionOf = (method, params) => (method === 'logsSubscribe' ? params?.[0]?.mentions?.[0] ?? null : null);
const isHeavy = (method, params) => method === 'programSubscribe' || (method === 'logsSubscribe' && (typeof params?.[0] === 'string' || PROGRAMS.has(mentionOf(method, params))));

// One upstream socket. Solana gives identical subscriptions on one connection the same id (seen 2026-12-18), and it
// treats a left-out option and its default as identical. So an id can belong to several of ours, and to the heartbeat:
// each gets the frame, and the upstream is told to stop only when the last one leaves.
class Lane {
  constructor(hub, name) { Object.assign(this, { hub, name, ws: null, open: false, pending: new Map(), byUpstreamId: new Map(), released: new Map(), reqId: 1, closes: 0, badFrames: 0, stalls: 0, backoff: 250, lastMessageAt: 0, lastSlot: null, lastSlotAt: 0, beatId: null, heartbeat: null, urlIndex: 0, failedConnects: 0 }); }
  url() { return this.hub.urls[this.urlIndex % this.hub.urls.length]; }
  // Another URL after 3 failed connects in a row or a stall. Logs and status show the host only: a path can hold a key.
  next(why) {
    this.failedConnects = 0;
    if (this.hub.urls.length < 2) return;
    this.urlIndex = (this.urlIndex + 1) % this.hub.urls.length;
    this.hub.log(`${this.name} socket moves to ${hostOf(this.url())} after ${why}`);
  }
  ensure() {
    if (this.ws || this.hub.stopped) return;
    const ws = this.ws = new WebSocket(this.url());
    ws.onopen = () => {
      if (this.ws !== ws) return;
      ws.opened = true; this.failedConnects = 0;
      this.open = true; this.backoff = 250; this.lastMessageAt = Date.now();
      if (this.closes) this.hub.log(`${this.name} socket reconnected`);
      // Client subscriptions first: they are what the reconnect is for.
      for (const s of this.hub.subs.values()) if (s.lane === this) this.subscribe(s, true);
      // A slot stream of our own, hidden from clients: a socket that goes quiet on it has stalled.
      const id = this.reqId++;
      this.pending.set(id, { beat: true });
      ws.send(JSON.stringify({ jsonrpc: '2.0', id, method: 'slotSubscribe', params: [] }));
    };
    ws.onmessage = e => {
      if (this.ws !== ws) return;   // an abandoned socket
      this.lastMessageAt = Date.now();
      // A proxy can answer with an HTML error page. One bad frame must not take the process down.
      let m;
      try { m = JSON.parse(String(e.data)); } catch { this.badFrames++; return; }
      if (m && typeof m === 'object') this.onMessage(m); else this.badFrames++;
    };
    ws.onerror = () => {};
    ws.onclose = () => this.closed(ws);
  }
  // Runs once per socket, from its close event or from the stall path when close never fires.
  closed(ws) {
    if (this.ws !== ws) return;
    this.ws = null; this.open = false; this.closes++; this.beatId = null; this.heartbeat = null;
    if (!ws.opened && ++this.failedConnects >= 3) this.next('3 failed connects');
    this.pending.clear(); this.byUpstreamId.clear(); this.released.clear();
    for (const s of this.hub.subs.values()) if (s.lane === this) s.upstreamId = null;
    if (this.hub.stopped) return;
    if (![...this.hub.subs.values()].some(s => s.lane === this)) return this.hub.log(`${this.name} socket closed, no subscriptions left`);
    this.hub.log(`${this.name} socket closed, reconnecting in ${this.backoff} ms`);
    setTimeout(() => this.ensure(), this.backoff);
    this.backoff = Math.min(this.backoff * 2, 10_000);
  }
  // Open with no message for stallMs: close it, and if close does not fire within closeWaitMs, reconnect anyway.
  watch(now) {
    if (!this.open || this.heartbeat === false || now - this.lastMessageAt < this.hub.stallMs) return;
    const ws = this.ws;
    this.stalls++;
    this.open = false;
    this.hub.log(`${this.name} socket stalled, no message for ${now - this.lastMessageAt} ms`);
    this.next('a stall');
    try { ws.close(); } catch { /* already closing */ }
    setTimeout(() => this.closed(ws), this.hub.closeWaitMs).unref?.();
  }
  subscribe(s, reconnect = false) {
    if (!this.open) return this.ensure();
    const id = this.reqId++;
    this.pending.set(id, { s, reconnect });
    this.ws.send(JSON.stringify({ jsonrpc: '2.0', id, method: s.method, params: s.params }));
  }
  unsubscribe(s) {
    if (!this.open || s.upstreamId === null) return;
    const id = s.upstreamId, owners = this.byUpstreamId.get(id);
    s.upstreamId = null;
    owners?.delete(s);
    if (owners && !owners.size) this.byUpstreamId.delete(id);
    this.release(id, s.method);
  }
  release(id, method) {
    // The heartbeat is a slotSubscribe too, and may still be waiting for its own ack.
    if (!this.open || this.byUpstreamId.has(id) || id === this.beatId || (method === 'slotSubscribe' && this.heartbeat !== false)) return;
    const reqId = this.reqId++;
    this.released.set(id, reqId);
    this.ws.send(JSON.stringify({ jsonrpc: '2.0', id: reqId, method: method.replace('Subscribe', 'Unsubscribe'), params: [id] }));
  }
  onMessage(m) {
    if (m.id !== undefined) {
      const p = this.pending.get(m.id);
      this.pending.delete(m.id);
      if (!p) return;
      if (p.beat) {
        if (!m.error) { this.beatId = m.result; this.heartbeat = true; return; }
        // Without a heartbeat a quiet but healthy socket would look stalled every stallMs, forever.
        this.heartbeat = false;
        this.hub.log(`${this.name} socket refused the slotSubscribe heartbeat (${m.error.code ?? ''} ${String(m.error.message || '').slice(0, 80)}), stall watchdog off for this socket`);
        return;
      }
      // Everyone left, or it timed out, before the upstream answered: nobody owns this upstream subscription.
      if (this.hub.subs.get(p.s.key) !== p.s) {
        if (!m.error && m.result !== undefined) this.release(m.result, p.s.method);
        this.orphans = (this.orphans || 0) + 1;
        return;
      }
      // Only a first subscribe fails its clients. A resubscribe after a reconnect is retried: one transient upstream
      // error must not silently end a coin's stream.
      if (m.error) return p.s.acked ? this.hub.resubscribeFailed(p.s, this, m.error) : this.hub.fail(p.s, m.error);
      // An identical subscription was ended after this one was sent, which ended this one too. Ask again.
      if (this.released.get(m.result) > m.id) return this.subscribe(p.s, p.reconnect);
      this.released.delete(m.result);
      p.s.upstreamId = m.result;
      if (!this.byUpstreamId.has(m.result)) this.byUpstreamId.set(m.result, new Set());
      this.byUpstreamId.get(m.result).add(p.s);
      // A new subscription waits for its baseline in the sweep queue; one that was live before has a gap to fill.
      if (p.s.acked) p.s.dirty = true;
      this.hub.acked(p.s);
      return;
    }
    const sub = m.params?.subscription;
    if (sub !== undefined && sub === this.beatId) {
      const slot = m.params.result?.slot;
      if (typeof slot !== 'number') return;   // not a slot frame: nothing to pass on either
      this.lastSlot = slot; this.lastSlotAt = Date.now();
      // A subscription acked before this socket's first slot: estimate the slot at its ack from this one.
      for (const s of this.hub.subs.values()) {
        if (s.lane !== this || !s.acked || s.baselined || s.ackSlot !== null || s.ackSlotLate) continue;
        const ago = this.lastSlotAt - s.ackedAt;
        if (ago > LATE_SLOT_MS) continue;
        s.ackSlot = slot - Math.ceil(ago / SLOT_MS) - LATE_SLOT_MARGIN;
        s.ackSlotLate = true;
      }
    }
    for (const s of this.byUpstreamId.get(sub) ?? []) this.hub.deliver(s, m.params.result);
  }
  status(now = Date.now()) {
    return { url: hostOf(this.url()), connected: this.open, heartbeat: this.heartbeat, lastMessageAgoMs: this.lastMessageAt ? now - this.lastMessageAt : null, lastSlot: this.lastSlot, stalls: this.stalls, closes: this.closes, badFrames: this.badFrames };
  }
}

export class Hub {
  // sweepPerSec: routine history passes started per tick, doubled while a subscription waits for a baseline or a gap.
  constructor({ url, gateway, sweepMs = 20_000, settleMs = 10_000, ackMs = 15_000, sweepPerSec = 1, tickMs = 1_000, stallMs = 15_000, closeWaitMs = 2_000, log = () => {} }) {
    Object.assign(this, { urls: [].concat(url), gateway, sweepMs, settleMs, ackMs, sweepPerSec, stallMs, closeWaitMs, log });
    this.light = new Lane(this, 'light');
    this.heavy = new Lane(this, 'heavy');
    this.subs = new Map();          // method+params -> shared subscription
    this.ids = new Map();           // client-facing id -> { s, client }
    this.txSubs = new Map();        // transactionSubscribe id -> state
    this.nextId = 1;
    this.recovered = 0; this.unrecovered = 0; this.repairTruncated = 0; this.resubscribeFailures = 0; this.roomWaits = 0;
    this.sweepBacklog = 0;
    this.gaps = { pages: 0, queued: 0, completed: 0, abandoned: 0, failures: 0 };
    this.timer = setInterval(() => this.tick(), tickMs);
    this.timer.unref?.();
  }

  // client: { send(obj) }. Resolves to the subscription id the client sees.
  subscribe(client, method, params) { return this.open(client, method, params).ready; }

  // A new tracker can join an already-running subscription whose original ack is hours old.
  currentSlot(id) {
    const lane = this.ids.get(id)?.s.lane;
    return lane && Date.now() - lane.lastSlotAt < SLOT_FRESH_MS ? lane.lastSlot : null;
  }

  // The id exists at once, so a caller can drop it while the upstream has not answered yet.
  open(client, method, params) {
    const key = method + JSON.stringify(params);
    let s = this.subs.get(key);
    const id = this.nextId++;
    if (!s) {
      s = { key, method, params, createdAt: Date.now(), lastPass: 0, interval: this.sweepMs, lastRows: null, dirty: false, followUpAt: 0, upstreamId: null, acked: false, waiters: new Map(), clients: new Map(), lane: isHeavy(method, params) ? this.heavy : this.light, mention: mentionOf(method, params), seen: new Map(), pending: new Map(), backlog: [], queued: new Set(), sweptTo: null };
      this.subs.set(key, s);
      s.timer = setTimeout(() => this.fail(s, { code: -32000, message: `homerpc: upstream did not answer ${method} within ${this.ackMs / 1000} s` }), this.ackMs);
      s.timer.unref?.();
      s.lane.ensure();
      s.lane.subscribe(s);
    }
    s.clients.set(id, client);
    this.ids.set(id, { s, client });
    if (s.acked) return { id, ready: Promise.resolve(id) };
    return { id, ready: new Promise((resolve, reject) => s.waiters.set(id, { resolve, reject })) };
  }

  acked(s) {
    s.retryMs = 0;
    s.feedSince = Date.now();
    s.missedLive = 0;
    if (!s.acked) {
      // Where this subscription starts: the baseline later anchors here, not at whenever its slot in the queue comes.
      const lane = s.lane, now = Date.now();
      s.ackedAt = now;
      s.ackSlot = lane.lastSlot !== null && now - lane.lastSlotAt < SLOT_FRESH_MS ? lane.lastSlot : null;
    }
    s.acked = true;
    clearTimeout(s.timer);
    for (const [id, w] of s.waiters) w.resolve(id);
    s.waiters.clear();
  }

  // An upstream rejection or a missing ack ends the subscription for every client that joined it.
  fail(s, err) {
    clearTimeout(s.timer);
    if (this.subs.get(s.key) === s) this.subs.delete(s.key);
    if (s.upstreamId !== null) s.lane.unsubscribe(s);
    for (const id of [...s.clients.keys()]) this.ids.delete(id);
    s.clients.clear();
    for (const [, w] of s.waiters) w.reject(err);
    s.waiters.clear();
  }

  resubscribeFailed(s, lane, err) {
    this.resubscribeFailures++;
    s.retryMs = s.retryMs ? Math.min(s.retryMs * 2, 30_000) : 2_000;
    this.log(`resubscribe ${s.method} ${s.mention || ''} refused (${err?.code ?? ''} ${String(err?.message || '').slice(0, 80)}), retry in ${s.retryMs} ms`);
    const ws = lane.ws;
    // A socket that closes meanwhile resubscribes everything on its own reconnect.
    setTimeout(() => { if (lane.ws === ws && lane.open && this.subs.get(s.key) === s && s.upstreamId === null) lane.subscribe(s, true); }, s.retryMs).unref?.();
  }

  // Only the client that owns an id may end it.
  unsubscribe(client, id) {
    if (this.ids.get(id)?.client !== client) return false;
    return this.drop(id);
  }
  dropClient(client) { for (const [id, v] of [...this.ids]) if (v.client === client) this.drop(id); }
  drop(id) {
    const v = this.ids.get(id);
    if (!v) return false;
    this.ids.delete(id);
    v.s.clients.delete(id);
    const w = v.s.waiters.get(id);
    if (w) { v.s.waiters.delete(id); w.reject({ code: -32000, message: 'homerpc: subscription closed before the upstream answered' }); }
    if (!v.s.clients.size) {
      clearTimeout(v.s.timer);
      v.s.lane.unsubscribe(v.s);   // an unacked one is unsubscribed when its ack arrives
      this.subs.delete(v.s.key);
    }
    return true;
  }

  fresh(s, sig) {
    if (s.seen.has(sig)) return false;
    s.seen.set(sig, true);
    if (s.seen.size > SEEN_MAX) {
      for (const k of [...s.seen.keys()].slice(0, s.seen.size - SEEN_KEEP)) s.seen.delete(k);
      s.prunes = (s.prunes || 0) + 1;
    }
    return true;
  }

  deliver(s, result, source = 'live') {
    const sig = result?.value?.signature;
    if (s.method === 'logsSubscribe' && sig) {
      if (source === 'live') {
        s.feedSince = Date.now();
        s.missedLive = 0;
      }
      if (!this.fresh(s, sig)) return;
    }
    const method = NOTIFY[s.method] ?? s.method.replace('Subscribe', 'Notification');
    for (const [id, client] of s.clients) client.send({ jsonrpc: '2.0', method, params: { result, subscription: id } }, source);
  }

  // Replays landed transactions the socket missed, read from history. Only single-address logs subscriptions can be
  // repaired this way; failed transactions aren't replayed.
  // Resolves true when the pass completed.
  async repair(s) {
    if (!this.repairable(s) || s.repairing) return false;
    s.repairing = true;
    try {
      // First pass only marks where this subscription starts. It must not touch `seen`: a row can reach history before
      // it reaches the socket, and marking it would make deliver() throw the live copy away.
      if (!s.baselined) {
        const page = await this.gateway.signatures(s.mention, { limit: PAGE, commitment: 'confirmed' }, BACKGROUND);
        const slot = s.ackSlot, time = slot == null ? (s.ackedAt ?? Date.now()) / 1000 - BLOCKTIME_SKEW_SECS : null;
        const before = r => slot != null ? r.slot < slot : r.blockTime != null && r.blockTime <= time;
        const anchor = page.find(before);   // newest first
        if (anchor) this.checkpoint(s, anchor);
        else if (page.length < PAGE) this.checkpoint(s, null);   // the whole history is after the ack
        else {
          this.checkpoint(s, page.at(-1));
          // The temporary checkpoint may itself be a miss. Include it by starting one signature earlier.
          // Keep the original ack boundary, even if a heartbeat arrives on a later pass.
          s.gap = { before: page.at(-2).signature, slot, time, attempts: 0 };
          this.truncate(s, `baseline found no row from before the ack in the newest ${PAGE}`);
        }
        s.baselined = true;
        s.dueNow = true;   // rows after the anchor that the socket missed are compared by the next pass
        return true;
      }
      const started = Date.now();
      const { rows, truncated, remaining } = await this.fetchSince(s);
      s.lastRows = rows.length;
      // The next first page fits about twice what this pass found, so a quiet coin costs one small call.
      s.firstPage = Math.min(PAGE, Math.max(FIRST_PAGE_MIN, 2 * rows.length + 20));
      if (truncated) this.truncate(s, `${PAGES * PAGE} rows read without reaching the last checkpoint`);
      // Fetch: everything new goes on the backlog and the checkpoint moves at once, so a long recovery never makes the
      // next pass read further back.
      const cutoff = Date.now() / 1000 - this.settleMs / 1000;
      const settled = rows.filter(r => !r.blockTime || r.blockTime <= cutoff);
      if (truncated && settled.length) {
        if (s.gap) this.gaps.abandoned++;
        s.gap = { before: rows.at(-1).signature, target: s.sweptTo, slot: s.sweptSlot,
          prunes: s.sweptPrunes, attempts: 0 };
      }
      // New history is evidence of activity. Ignore old gap pages and disconnect backfills.
      if (s.lane?.open && s.upstreamId != null) {
        for (const r of settled) {
          if (!r.err && !s.seen.has(r.signature) && r.blockTime * 1000 >= s.feedSince - 1000)
            s.missedLive++;
        }
      }
      this.enqueue(s, settled);
      let dropped = 0;
      while (s.backlog.length > BACKLOG_MAX) { s.queued.delete(s.backlog.shift().sig); dropped++; }
      if (dropped) {
        this.unrecovered += dropped;
        s.truncated = true;
        this.log(`repair backlog for ${s.mention} over ${BACKLOG_MAX}: ${dropped} oldest rows dropped unrecovered`);
      }
      if (settled.length) this.checkpoint(s, settled[0]);
      if (s.gap && !truncated && remaining >= PAGE && s.backlog.length <= BACKLOG_MAX - PAGE && this.room()) {
        await this.continueGap(s, cutoff);
      }
      await this.drain(s, started);
      return true;
    } catch (e) {
      this.repairFailures = (this.repairFailures || 0) + 1;
      this.lastRepairError = `${new Date().toISOString().slice(11, 19)} ${s.baselined ? 'repair' : 'baseline'}: ${String(e?.rpc?.message || e?.message || e).slice(0, 160)}`;
      this.log(`${s.baselined ? 'repair' : 'baseline'} failed for ${s.mention}: ${String(e?.rpc?.message || e?.message || e).slice(0, 160)}`);
      return false;   // an unbaselined or dirty subscription stays urgent, so the next tick retries it
    } finally { s.repairing = false; }
  }

  enqueue(s, rows) {
    for (let i = rows.length - 1; i >= 0; i--) {   // oldest first
      const r = rows[i];
      if (r.err || s.seen.has(r.signature) || s.pending.has(r.signature) || s.queued.has(r.signature)) continue;
      s.backlog.push({ sig: r.signature, slot: r.slot });
      s.queued.add(r.signature);
    }
  }

  // Never move the live checkpoint backwards. An older page is optional, so a failed fetch cannot block the drain.
  // Stop if the seen window rotated since the old checkpoint, including while the request was in flight.
  async continueGap(s, cutoff) {
    const gap = s.gap;
    const abandon = () => { this.gaps.abandoned++; s.gap = null; };
    if (gap.prunes !== s.prunes) return abandon();
    gap.attempts++;
    try {
      const page = await this.gateway.signatures(s.mention, { before: gap.before, limit: PAGE, commitment: 'confirmed' },
        { priority: 'background', maxWaitMs: 0 });
      if (gap.prunes !== s.prunes) return abandon();
      this.gaps.pages++;
      const end = page.findIndex(r => r.signature === gap.target || (gap.slot != null && r.slot < gap.slot) ||
        (gap.time != null && (r.blockTime == null || r.blockTime <= gap.time)));
      if (gap.time != null && end >= 0 && page[end].blockTime == null) return abandon();
      const rows = end < 0 ? page : page.slice(0, end);
      // Retry the page after the settle delay instead of walking past a possible fork.
      if (!rows.some(r => r.blockTime && r.blockTime > cutoff)) {
        const n = s.backlog.length;
        this.enqueue(s, rows);
        this.gaps.queued += s.backlog.length - n;
        if (end >= 0 || page.length < PAGE) {
          this.gaps.completed++;
          s.gap = null;
          return;
        }
        gap.before = page.at(-1).signature;
        if (gap.attempts < GAP_ATTEMPTS) s.dueNow = true;
      }
    } catch { this.gaps.failures++; }
    if (gap.attempts >= GAP_ATTEMPTS) abandon();
  }

  // Drain: pending retries first, then the backlog oldest first, at most DRAIN_MAX recoveries or DRAIN_MS per pass. What
  // is left makes the subscription due again at once. A recovery that throws leaves its row at the head.
  async drain(s, started) {
    let n = 0, reached = 0;
    const room = () => n < DRAIN_MAX && Date.now() - started < DRAIN_MS;
    const pend = [...s.pending.keys()];
    for (const sig of pend) {
      if (!room()) break;
      reached++;
      if (s.seen.has(sig)) { s.pending.delete(sig); continue; }
      const p = s.pending.get(sig);
      if (!p) continue;
      n++;
      await this.recover(s, sig, p.slot);
    }
    while (s.backlog.length && room()) {
      const x = s.backlog[0];
      if (!s.seen.has(x.sig)) { n++; await this.recover(s, x.sig, x.slot); }
      s.backlog.shift();
      s.queued.delete(x.sig);
    }
    if (s.backlog.length || reached < pend.length) s.dueNow = true;
  }

  checkpoint(s, row) { s.sweptTo = row?.signature ?? null; s.sweptSlot = row?.slot ?? null; s.sweptPrunes = s.prunes; }

  // Rows since the checkpoint, newest first. No `until`: on the public endpoint a query cut by `until` took 4.3 to 5.6 s
  // where the same one cut by its limit took about 115 ms (measured 2026-11-09), so the cut is made here. The first page
  // is sized from the last pass; a page shorter than asked is the end of history. Should the checkpoint row vanish
  // (a fork, a lagging backend), its slot stops the walk, so older history is not taken for new rows.
  async fetchSince(s) {
    const rows = [], cap = PAGES * PAGE;
    let remaining = cap;
    let before = null, limit = s.firstPage || FIRST_PAGE;
    while (rows.length < cap) {
      limit = Math.min(limit, cap - rows.length);
      const page = await this.gateway.signatures(s.mention, { limit, commitment: 'confirmed', ...(before ? { before } : {}) }, BACKGROUND);
      remaining -= limit;
      for (const r of page) {
        if (s.sweptTo && r.signature === s.sweptTo) return { rows, truncated: false, remaining };
        if (s.sweptSlot !== null && s.sweptSlot !== undefined && r.slot < s.sweptSlot) return { rows, truncated: false, remaining };
        rows.push(r);
      }
      if (page.length < limit) return { rows, truncated: false, remaining };
      before = page.at(-1).signature;
      limit = PAGE;
    }
    return { rows, truncated: true };   // the cap ran out before the checkpoint
  }

  truncate(s, why) {
    this.repairTruncated++;
    s.truncated = true;
    s.dueNow = true;   // the next free slot, not sweepMs later
    this.log(`repair truncated for ${s.mention}: ${why}`);
  }

  // Public backends lag each other: history can list a row that getTransaction can't serve yet. A null answer keeps the
  // row pending for the next passes instead of losing it; after PENDING_TRIES it counts as unrecovered.
  async recover(s, sig, slot) {
    const res = await this.gateway.transaction([sig, { encoding: 'json', maxSupportedTransactionVersion: 1, commitment: 'confirmed' }], { maxWaitMs: 60_000, priority: 'live' });
    if (res.result) {
      s.pending.delete(sig);
      this.recovered++;
      this.deliver(s, { context: { slot }, value: { signature: sig, err: null, logs: res.result.meta?.logMessages ?? [] } }, 'repair');
      return;
    }
    const p = s.pending.get(sig) || { slot, tries: 0 };
    if (++p.tries >= PENDING_TRIES) { s.pending.delete(sig); this.unrecovered++; return; }
    s.pending.set(sig, p);
    while (s.pending.size > PENDING_MAX) { s.pending.delete(s.pending.keys().next().value); this.unrecovered++; }
  }

  // On a fresh socket the ack comes before the first heartbeat slot. A baseline that ran then would fall back to block
  // time and its 2 s allowance, replaying rows from before the subscription.
  baselineReady(s, now) {
    const lane = s.lane;
    return lane.lastSlotAt >= (s.ackedAt ?? 0) || now - (s.ackedAt ?? 0) >= BASELINE_WAIT_MS || lane.heartbeat === false;
  }

  repairable(s) { return !!s.mention && s.lane !== this.heavy &&
    (!s.clients?.size || [...s.clients.values()].some(c => !c.tradesOnly)); }
  urgent(s, now) { return !s.baselined || s.dirty || s.dueNow || (s.followUpAt > 0 && now >= s.followUpAt); }

  // One history pass per subscription at once would spend the whole rate limit in one tick and starve the sites, so
  // passes start at a fixed rate: unbaselined and reconnected first, then the longest-unchecked.
  tick() {
    if (this.stopped) return;
    const now = Date.now();
    this.light.watch(now); this.heavy.watch(now);
    const live = [...this.subs.values()].filter(s => this.repairable(s) && s.upstreamId !== null);
    const rate = live.some(s => !s.baselined || s.dirty) ? this.sweepPerSec * 2 : this.sweepPerSec;
    const due = live.filter(s => !s.repairing && (s.baselined || this.baselineReady(s, now)) && (this.urgent(s, now) || now - s.lastPass >= s.interval));
    this.sweepBacklog = due.length;
    due.sort((a, b) => (this.urgent(b, now) - this.urgent(a, now)) || ((a.lastPass || a.createdAt) - (b.lastPass || b.createdAt)));
    // A pass starts only when the pool could send its history call now. On the public endpoint that is 10 per 10 s,
    // background work keeping 2 free (see RateWindow in pool.mjs: in practice about 0.65 background calls a second),
    // so with many subscriptions passes wait their turn here, urgent first, instead of
    // queueing in the pool and failing after its 20 s wait. A pass spends its first call before pass() returns.
    for (const s of due.slice(0, rate)) {
      if (!this.room()) { this.roomWaits++; break; }
      this.pass(s, now);
    }
  }

  room() { return this.gateway.pool?.room ? this.gateway.pool.room('getSignaturesForAddress', 'background') : true; }

  async pass(s, now = Date.now()) {
    const dirty = s.dirty;
    s.lastPass = now;
    s.dueNow = false;
    if (s.followUpAt && now >= s.followUpAt) s.followUpAt = 0;
    s.lastRows = null;
    const ok = await this.repair(s);
    // The first pass after a reconnect skips rows younger than settleMs, so a second one comes once they settle.
    if (ok && dirty) { s.dirty = false; s.followUpAt = now + this.settleMs + 1_000; }
    if (ok) this.pace(s);
  }

  // A busy coin gets checked more often, so one pass keeps up with it; a quiet one drifts back to sweepMs.
  pace(s) {
    if (s.lastRows === null) return;   // a baseline says nothing about the rate
    const floor = Math.min(MIN_INTERVAL_MS, this.sweepMs);
    if (s.lastRows > PAGES * PAGE / 2) s.interval = Math.max(floor, Math.round(s.interval / 2));
    else if (s.lastRows < PAGES * PAGE / 10) s.interval = Math.min(this.sweepMs, s.interval * 2);
  }

  // Helius transactionSubscribe from logs subscriptions plus getTransaction. Throughput is capped by free
  // getTransaction, so a queue over QUEUE_MAX drops the oldest and counts it.
  async transactionSubscribe(client, params) {
    const [filter = {}, opts = {}] = params;
    const include = filter.accountInclude || [], exclude = new Set(filter.accountExclude || []), required = filter.accountRequired || [];
    if (!include.length || include.length > 200) throw { code: -32602, message: 'homerpc: transactionSubscribe needs 1 to 200 accountInclude addresses' };
    const cfg = { encoding: opts.encoding || 'base64', maxSupportedTransactionVersion: opts.maxSupportedTransactionVersion ?? 0, commitment: 'confirmed' };
    // The account keys can only be read from a decoded transaction.
    const filtered = exclude.size > 0 || required.length > 0;
    if (filtered && !['json', 'jsonParsed'].includes(cfg.encoding)) throw { code: -32602, message: `homerpc: accountExclude and accountRequired need encoding json or jsonParsed, not ${cfg.encoding}` };
    const id = this.nextId++, seen = new Set(), queue = [], t = { id, inner: [], dropped: 0, stopped: false, client };
    const keys = tx => [...(tx.transaction?.message?.accountKeys || []).map(k => k.pubkey || k), ...(tx.meta?.loadedAddresses?.writable || []), ...(tx.meta?.loadedAddresses?.readonly || [])];
    const fetchTx = async sig => {
      for (let i = 0; i < 4 && !t.stopped; i++) {
        const r = await this.gateway.transaction([sig, cfg]);
        if (r.result) return r.result;
        await sleep(1200);
      }
      return null;
    };
    const worker = async () => {
      while (queue.length && !t.stopped) {
        const { sig, slot } = queue.shift();
        let tx = null;
        try { tx = await fetchTx(sig); } catch { /* upstream busy */ }
        if (t.stopped) break;
        if (!tx) { t.dropped++; continue; }
        if (filtered) {
          const k = keys(tx);
          if (k.some(a => exclude.has(a)) || !required.every(a => k.includes(a))) continue;
        }
        client.send({ jsonrpc: '2.0', method: 'transactionNotification', params: { subscription: id, result: { signature: sig, slot, transaction: { transaction: tx.transaction, meta: tx.meta, version: tx.version } } } });
      }
      t.running--;
    };
    t.running = 0;
    const inner = {
      send: m => {
        const r = m.params?.result, v = r?.value;
        if (!v || seen.has(v.signature) || (v.err && filter.failed !== true)) return;
        seen.add(v.signature);
        if (seen.size > SEEN_MAX) seen.clear();
        queue.push({ sig: v.signature, slot: r.context.slot });
        if (queue.length > QUEUE_MAX) { queue.shift(); t.dropped++; }
        if (t.running < 4) { t.running++; worker(); }
      },
    };
    // Registered before awaiting, so a client that leaves meanwhile takes all of it down with it.
    this.txSubs.set(id, t);
    const opened = include.map(a => this.open(inner, 'logsSubscribe', [{ mentions: [a] }, { commitment: 'confirmed' }]));
    t.inner = opened.map(o => o.id);
    const settled = await Promise.allSettled(opened.map(o => o.ready));
    const failed = settled.find(r => r.status === 'rejected');
    if (t.stopped || failed) {
      this.endTransactionSub(t);
      throw failed && !t.left ? failed.reason : { code: -32000, message: 'homerpc: client left before the subscription was ready' };
    }
    return id;
  }

  transactionUnsubscribe(client, id) {
    const t = this.txSubs.get(id);
    if (!t || t.client !== client) return false;
    this.endTransactionSub(t);
    return true;
  }

  endTransactionSub(t) {
    t.stopped = true;
    t.inner.forEach(i => this.drop(i));
    this.txSubs.delete(t.id);
  }

  dropAll(client) {
    for (const t of [...this.txSubs.values()]) if (t.client === client) { t.left = true; this.endTransactionSub(t); }
    this.dropClient(client);
  }

  status() {
    const all = [...this.subs.values()], now = Date.now();
    return {
      silentFeeds: all.filter(s => s.missedLive > 0 && now - s.feedSince >= 30_000 &&
        s.upstreamId != null && s.lane.open && s.lane.heartbeat && now - s.lane.lastSlotAt < this.stallMs)
        .map(s => ({ address: s.mention, silentMs: now - s.feedSince, missed: s.missedLive })),
      subscriptions: all.length, clients: this.ids.size,
      lossy: all.filter(s => s.lane === this.heavy).map(s => s.mention || s.method),
      detached: all.filter(s => s.upstreamId === null).length,   // no live upstream subscription right now
      resubscribeFailures: this.resubscribeFailures,
      repairTruncated: this.repairTruncated,
        gaps: { ...this.gaps, active: all.filter(s => s.gap).length },
      truncated: all.filter(s => s.truncated).map(s => s.mention),
      // Subscriptions checked more often than sweepMs because their last passes read many rows.
      fastSweeps: all.filter(s => this.repairable(s) && s.interval < this.sweepMs).map(s => ({ address: s.mention, intervalSecs: s.interval / 1000 })),
      socketCloses: { light: this.light.closes, heavy: this.heavy.closes },
      badFrames: { light: this.light.badFrames, heavy: this.heavy.badFrames },
      lanes: { light: this.light.status(), heavy: this.heavy.status() },
      unbaselined: all.filter(s => this.repairable(s) && !s.baselined).length,
      sweepBacklog: this.sweepBacklog, roomWaits: this.roomWaits,
      sweepCycleSecs: Math.max(this.sweepMs / 1000, Math.ceil(all.filter(s => this.repairable(s)).length / this.sweepPerSec)),
      recovered: this.recovered, unrecovered: this.unrecovered, pending: all.reduce((n, s) => n + s.pending.size, 0), backlog: all.reduce((n, s) => n + s.backlog.length, 0), repairFailures: this.repairFailures || 0, lastRepairError: this.lastRepairError || null,
      transactionSubs: [...(this.txSubs.values())].map(t => ({ id: t.id, dropped: t.dropped })),
    };
  }

  stop() {
    this.stopped = true;
    clearInterval(this.timer);
    this.light.ws?.close(); this.heavy.ws?.close();
  }
}
