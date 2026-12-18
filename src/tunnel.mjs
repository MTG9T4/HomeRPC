// The tunnel's secret URL and token. The token is read and written here and never printed.
import { readFileSync, writeFileSync, existsSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { join } from 'node:path';

export const SECRET_USAGE = 'usage: node homerpc.mjs secret-url | your-secret-manager';

export function readTunnel(dataDir) {
  const f = join(dataDir, 'tunnel.json');
  if (!existsSync(f)) throw new Error('no tunnel set up: run node homerpc.mjs tunnel-init <hostname> first');
  return JSON.parse(readFileSync(f, 'utf8'));
}

// Writes the URL only into a pipe, so it can go straight into a secret manager and never onto a screen.
export function secretUrl({ dataDir, isTTY = process.stdout.isTTY, out = t => process.stdout.write(t), err = t => process.stderr.write(t) }) {
  if (isTTY) { err(`refusing to print the secret URL to a terminal. ${SECRET_USAGE}\n`); return 1; }
  const { host, token } = readTunnel(dataDir);
  out(`wss://${host}/t/${token}`);
  return 0;
}

export function rotateToken({ dataDir }) {
  const t = readTunnel(dataDir);
  writeFileSync(join(dataDir, 'tunnel.json'), JSON.stringify({ ...t, token: randomBytes(32).toString('base64url') }));
  return 'new token written. Restart homerpc (node homerpc.mjs off, then on) and set the secret again: node homerpc.mjs secret-url | your-secret-manager';
}
