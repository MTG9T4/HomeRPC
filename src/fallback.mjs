// Keep credentials out of the normal pool, errors, metrics and redirect targets.
import { validateHeaderName, validateHeaderValue } from 'node:http';

export function validateFallback(f) {
  try {
    if (!f || typeof f !== 'object' || Array.isArray(f) ||
        Object.keys(f).some(k => !['url', 'headers', 'decline', 'waitMs'].includes(k))) throw Error();
    if (typeof f.url !== 'string') throw Error();
    const u = new URL(f.url);
    if (u.username || u.password || u.hash || (u.protocol !== 'https:' &&
        !(u.protocol === 'http:' && ['127.0.0.1', '[::1]', 'localhost'].includes(u.hostname)))) throw Error();
    if (f.headers !== undefined) {
      if (!f.headers || typeof f.headers !== 'object' || Array.isArray(f.headers)) throw Error();
      for (const [name, value] of Object.entries(f.headers)) {
        if (/^(host|content-.*|connection|transfer-encoding|upgrade|proxy-.*|cookie|__proto__)$/i.test(name) ||
            typeof value !== 'string' || !value.trim()) throw Error();
        validateHeaderName(name);
        validateHeaderValue(name, value);
      }
    }
    if (f.waitMs !== undefined && !(Number.isInteger(f.waitMs) && f.waitMs >= 0 && f.waitMs <= 60000)) throw Error();
    if (f.decline !== undefined && !(Array.isArray(f.decline) && f.decline.every(m => typeof m === 'string' && /^get\w+$|^searchAssets$/.test(m)))) throw Error();
    sensitive(f);
  } catch { throw Error('upstreams.json: invalid fallback url, headers, decline or waitMs'); }
}

// Never return provider diagnostics. Also reject a success that reflects a configured credential.
function sensitive(f) {
  const u = new URL(f.url);
  const path = u.pathname.split('/').filter(Boolean).map(decodeURIComponent);
  const values = [f.url, u.href, ...u.searchParams.values(), ...path.filter(p => !/^(?:rpc|api|v\d+|mainnet|solana)$/i.test(p)),
    ...Object.values(f.headers || {}).flatMap(v => [v, v.replace(/^\S+\s+/, '')])];
  return [...new Set(values.filter(Boolean).flatMap(v => [JSON.stringify(v).slice(1, -1), encodeURIComponent(v)]))];
}

export function createFallback(config, countMethod) {
  const stats = { enabled: !!config, forwarded: 0, succeeded: 0, failed: 0, saturated: 0, reasons: {}, methods: {} };
  const secrets = config ? sensitive(config) : [];
  let active = 0;
  async function forward({ method, params = [], id = null }, reason) {
    const error = (code = -32000, message = 'fallback unavailable') => ({ jsonrpc: '2.0', id, error: { code, message: 'homerpc: ' + message } });
    if (active >= 100) { stats.saturated++; return error(-32429, 'fallback busy'); }
    active++;
    stats.forwarded++;
    stats.reasons[reason] = (stats.reasons[reason] || 0) + 1;
    countMethod(stats.methods, method);
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 15000);
    try {
      const response = await fetch(config.url, { method: 'POST', redirect: 'error', signal: controller.signal,
        headers: { ...config.headers, 'content-type': 'application/json' },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
      if (!response.ok) throw Error();
      const chunks = [];
      let size = 0;
      for await (const chunk of response.body) {
        if ((size += chunk.length) > 32 * 2 ** 20) throw Error();
        chunks.push(chunk);
      }
      const body = JSON.parse(Buffer.concat(chunks).toString());
      if (body?.id !== 1 || body.jsonrpc !== '2.0') throw Error();
      if (body.error) {
        stats.failed++;
        return error(Number.isSafeInteger(body.error.code) ? body.error.code : -32000, 'fallback RPC error');
      }
      if (!Object.hasOwn(body, 'result')) throw Error();
      const text = JSON.stringify(body.result);
      if (secrets.some(v => text.includes(v))) throw Error();
      stats.succeeded++;
      return { jsonrpc: '2.0', id, result: body.result };
    } catch {
      stats.failed++;
      return error();
    } finally {
      clearTimeout(timer);
      controller.abort();
      active--;
    }
  }
  return { stats, forward };
}
