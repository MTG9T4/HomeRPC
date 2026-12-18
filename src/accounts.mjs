// Group only calls the same source could satisfy in either form.
const alphabet = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
function address(s) {
  if (typeof s !== 'string' || s.length < 32 || s.length > 44) return false;
  let n = 0n;
  for (const ch of s) {
    const digit = alphabet.indexOf(ch);
    if (digit < 0) return false;
    n = n * 58n + BigInt(digit);
  }
  return /^1*/.exec(s)[0].length + (n ? Math.ceil(n.toString(2).length / 8) : 0) === 32;
}

const uint = n => Number.isSafeInteger(n) && n >= 0;
export function accountGroup(params, opts) {
  if (!Array.isArray(params) || params.length !== 2 || !address(params[0])) return;
  const c = params[1], slice = c?.dataSlice;
  if (c?.encoding !== 'base64' || Object.keys(c).some(k => !['encoding', 'dataSlice', 'commitment', 'minContextSlot'].includes(k))) return;
  if ('commitment' in c && !['confirmed', 'processed', 'finalized'].includes(c.commitment)) return;
  if ('minContextSlot' in c && !uint(c.minContextSlot)) return;
  if ('dataSlice' in c && (!uint(slice?.offset) || !uint(slice?.length) || Object.keys(slice).length !== 2)) return;
  return JSON.stringify([c.commitment, c.minContextSlot, slice?.offset, slice?.length,
    opts.priority, opts.maxWaitMs, opts.historyOnly, opts.source, opts.batchId]);
}

export class Accounts {
  constructor(pool) {
    this.pool = pool;
    // A method-specific upstream must never silently change a client's source policy.
    this.compatible = !pool.upstreams || pool.upstreams.some(u => !u.relay && u.serves('getAccountInfo') && u.serves('getMultipleAccounts'));
    this.groups = new Map();
    this.stats = { eligible: 0, singles: 0, groups: 0, groupedKeys: 0, failures: 0 };
  }

  add(key, [address, config], options) {
    let group = this.groups.get(key);
    if (!group) {
      group = { key, config, options, entries: [], start: performance.now() };
      this.groups.set(key, group);
    }
    const p = new Promise((resolve, reject) => group.entries.push({ address, resolve, reject }));
    clearTimeout(group.timer);
    if (group.entries.length === 100) void this.flush(group);
    else if (options.batchId == null) {
      // Isolated reads wait briefly. Once a burst is evident, allow more sockets to arrive.
      const delay = group.entries.length === 1 ? 2 : Math.max(0, Math.min(16, 80 - (performance.now() - group.start)));
      group.timer = setTimeout(() => this.flush(group), delay);
    }
    return p;
  }

  flushBatch(id) {
    for (const g of this.groups.values()) if (g.options.batchId === id) void this.flush(g);
  }

  async flush({ key, entries, config, options }) {
    this.groups.delete(key);
    try {
      if (entries.length === 1) {
        this.stats.singles++;
        entries[0].resolve(await this.pool.call('getAccountInfo', [entries[0].address, config], options));
        return;
      }
      this.stats.groups++;
      this.stats.groupedKeys += entries.length;
      const reply = await this.pool.call('getMultipleAccounts', [entries.map(e => e.address), config],
        { ...options, maxBytes: 16 * 2 ** 20, combined: true });
      const { context, value } = reply.result ?? {};
      if (reply.error || !uint(context?.slot) || context.slot < (config.minContextSlot ?? 0) ||
          !Array.isArray(value) || value.length !== entries.length ||
          !value.every(v => v === null || (Array.isArray(v?.data) && v.data[1] === 'base64' && typeof v.data[0] === 'string'))) {
        this.stats.failures++;
        const error = reply.error ?? { code: -32000, message: 'homerpc: invalid grouped account response' };
        for (const e of entries) e.resolve({ error });
        return;
      }
      entries.forEach((e, i) => e.resolve({ result: { context, value: value[i] } }));
    } catch (err) {
      this.stats.failures++;
      for (const e of entries) e.reject(err);
    }
  }
}
