// Item 10: the README names every command and every status field it tells you to watch.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { start } from '../src/server.mjs';
import { fakeRpc, up, tmp } from './helpers.mjs';

const ROOT = join(import.meta.dirname, '..');
const readme = readFileSync(join(ROOT, 'README.md'), 'utf8');

test('every CLI command is in the README', () => {
  // The full usage line, not a single command's own usage message.
  const usage = [...readFileSync(join(ROOT, 'homerpc.mjs'), 'utf8').matchAll(/usage: node homerpc\.mjs ([^']+)'/g)].map(m => m[1]).find(u => u.includes('|'));
  assert.ok(usage.split('|').length >= 10, 'found the full usage line');
  for (const cmd of usage.split('|').map(x => x.trim().split(' ')[0])) assert.ok(readme.includes(`\`${cmd}`), cmd);
});

test('the launch night fields exist in /status', async () => {
  const a = await fakeRpc(() => ({ result: 1 })), dir = tmp();
  const s = await start({ port: 0, upstreams: [up('a', a.url)], wsUrl: 'ws://127.0.0.1:9', dataDir: dir });
  const st = await (await fetch(`http://127.0.0.1:${s.port}/status`)).json();
  const night = readme.slice(readme.indexOf('## Launch night'));
  for (const path of night.match(/`(hub|pool|tunnel)\.[\w.]+`/g).map(x => x.slice(1, -1))) {
    if (path.startsWith('tunnel.')) continue;   // added by the CLI's status, see supervise.test.mjs
    const v = path.split('.').reduce((o, k) => o?.[k], st);
    assert.notEqual(v, undefined, path);
  }
  for (const k of ['lastMessageAgoMs', 'stalls', 'socketCloses', 'limited']) assert.ok(night.includes(`\`${k}\``), k);
  assert.equal(readme.includes('—'), false, 'no em dashes');
  await s.stop(); a.close(); rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
