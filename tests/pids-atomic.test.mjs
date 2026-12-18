// pids.json is read by one process while another rewrites it. A reader must only ever see a whole file.
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { readFileSync, readdirSync, rmSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { tmp, sleep, until } from './helpers.mjs';

const SUPERVISE = pathToFileURL(join(import.meta.dirname, '..', 'src', 'supervise.mjs')).href;

// A writer in another process rewrites pids.json `count` times, 5 ms apart so a fast machine still gives the reader
// time to look (giving up after `ms`), alternating a
// server pid and null, the way the supervisor does around a restart. It never writes any other server pid. A count, not
// a duration: on a loaded machine one write has taken seconds (2026-11-10), and a time window then proves nothing.
function writer(dir, count, ms) {
  const code = `import { writeJsonAtomic } from ${JSON.stringify(SUPERVISE)}; import { join } from 'node:path';
const end = Date.now() + ${ms}; let n = 0;
let direct = 0;
while (n < ${count} && Date.now() < end) if (!writeJsonAtomic(join(${JSON.stringify(dir)}, 'pids.json'), { supervisor: 1, server: n++ % 2 ? null : 111, cloudflared: null })) direct++; else await new Promise(r => setTimeout(r, 5));
console.log(n + ' ' + direct);`;
  const p = spawn(process.execPath, ['--input-type=module', '-e', code], { stdio: ['ignore', 'pipe', 'inherit'] });
  let out = '';
  p.stdout.on('data', d => { out += d; });
  return new Promise(r => p.on('close', status => { const [writes, direct] = out.trim().split(' ').map(Number); r({ status, writes, direct }); }));
}

test('a reader never sees a partial pids.json while another process rewrites it', { timeout: 30_000 }, async () => {
  const dir = tmp();
  let finished = false;
  const done = writer(dir, 60, 20_000).then(w => { finished = true; return w; }), file = join(dir, 'pids.json');
  assert.equal(await until(() => existsSync(file), 10_000), true, 'the writer started');
  // A reader that polls every millisecond: far more often than anything in homerpc reads pids.json.
  let reads = 0, whole = 0, partial = 0, missing = 0, other = 0;
  while (!finished) {
    await sleep(1);
    reads++;
    let text;
    try { text = readFileSync(file, 'utf8'); } catch { missing++; continue; }
    let p;
    try { p = JSON.parse(text); } catch { partial++; continue; }
    if (p.supervisor === 1 && (p.server === 111 || p.server === null)) whole++; else other++;
  }
  const w = await done;
  assert.equal(w.status, 0);
  assert.equal(w.writes, 60, `the writer finished ${w.writes} of its 60 writes`);
  assert.equal(w.direct, 0, 'every write went through the rename');
  assert.ok(reads > 10, `${reads} reads`);
  assert.deepEqual({ partial, missing, other }, { partial: 0, missing: 0, other: 0 }, `${whole} whole reads`);
  assert.deepEqual(readdirSync(dir).filter(f => f.endsWith('.tmp')), [], 'no temp file left behind');
  rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
});
