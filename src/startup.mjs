// Start at login, for `always`. One plain file per system that the user can read or delete, with no admin rights:
// a .cmd in the Windows Startup folder, a LaunchAgent on macOS, a systemd user unit on Linux.
import { existsSync, lstatSync, mkdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join, posix, win32 } from 'node:path';

export function startupFiles({ platform = process.platform, env = process.env, home = homedir() } = {}) {
  if (platform === 'win32') {
    const roaming = env.APPDATA || win32.join(home, 'AppData', 'Roaming');
    return [win32.join(roaming, 'Microsoft', 'Windows', 'Start Menu', 'Programs', 'Startup', 'HomeRPC.cmd')];
  }
  if (platform === 'darwin') return [posix.join(home, 'Library', 'LaunchAgents', 'homerpc.plist')];
  if (platform === 'linux') {
    const units = posix.join(env.XDG_CONFIG_HOME || posix.join(home, '.config'), 'systemd', 'user');
    return [posix.join(units, 'homerpc.service'), posix.join(units, 'default.target.wants', 'homerpc.service')];
  }
  throw new Error(`start at login is not supported on ${platform}`);
}

const clean = values => {
  for (const v of values) if (/[\r\n\0"]/.test(v)) throw new Error('start at login does not support quotes or line breaks in a path');
};
// vars: HOMERPC_PORT and HOMERPC_DATA, so the login start uses the same port and folder as this one.
export function startupText({ platform = process.platform, node = process.execPath, script, vars = {} }) {
  const entries = Object.entries(vars).map(([k, v]) => [k, String(v)]);
  clean([node, script, ...entries.map(([, v]) => v)]);
  if (platform === 'win32') {
    const q = s => s.replaceAll('%', '%%');
    return ['@echo off', 'rem Starts HomeRPC when you sign in. Remove it with: node homerpc.mjs always off', 'chcp 65001 >nul',
      ...entries.map(([k, v]) => `set "${k}=${q(v)}"`), `"${q(node)}" "${q(script)}" on --always >nul 2>&1`, ''].join('\r\n');
  }
  if (platform === 'darwin') {
    const x = s => s.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
    return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>homerpc</string>
  <key>ProgramArguments</key><array>${[node, script, 'on', '--always'].map(s => `<string>${x(s)}</string>`).join('')}</array>
  <key>EnvironmentVariables</key><dict>${entries.map(([k, v]) => `<key>${k}</key><string>${x(v)}</string>`).join('')}</dict>
  <key>RunAtLoad</key><true/>
  <key>AbandonProcessGroup</key><true/>
</dict></plist>
`;
  }
  const q = s => `"${s.replaceAll('\\', '\\\\').replaceAll('%', '%%')}"`, arg = s => q(s).replaceAll('$', '$$$$');
  return `[Unit]
Description=HomeRPC, a local Solana RPC gateway

[Service]
Type=oneshot
RemainAfterExit=yes
KillMode=process
${entries.map(([k, v]) => `Environment=${q(`${k}=${v}`)}\n`).join('')}ExecStart=${arg(node)} ${arg(script)} on --always
ExecStop=${arg(node)} ${arg(script)} off

[Install]
WantedBy=default.target
`;
}

export function addStartup(o) {
  const [file, link] = startupFiles(o), text = startupText(o);
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, text, { mode: 0o600 });
  if (link) {
    mkdirSync(dirname(link), { recursive: true });
    rmSync(link, { force: true });
    symlinkSync(file, link);
  }
  return file;
}
export function removeStartup(o) {
  const files = startupFiles(o), had = existsSync(files[0]);
  for (const f of files) if (existsSync(f) || lstatSync(f, { throwIfNoEntry: false })) rmSync(f, { force: true });
  return had;
}
export function hasStartup(o) { try { return existsSync(startupFiles(o)[0]); } catch { return false; } }
