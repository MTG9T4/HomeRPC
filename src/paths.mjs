// Where data lives and how this copy is started. A clone keeps data/ beside the code. An npm install replaces its own
// folder on every update, so its data goes to .homerpc in the home folder.
import { homedir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

export const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
export function install(root = ROOT) {
  const parts = root.split(/[\\/]/);
  return !parts.includes('node_modules') ? 'clone' : parts.includes('_npx') ? 'npx' : 'npm';
}
export function dataDirOf({ root = ROOT, env = process.env, home = homedir() } = {}) {
  if (env.HOMERPC_DATA) return resolve(env.HOMERPC_DATA);
  return install(root) === 'clone' ? join(root, 'data') : join(home, '.homerpc');
}
const COMMAND = { clone: 'node homerpc.mjs', npm: 'homerpc', npx: 'npx homerpc' };
// Messages are written for a clone. Show the command that works for this install.
export const hint = (text, root = ROOT) => text.replaceAll(COMMAND.clone, COMMAND[install(root)]);
