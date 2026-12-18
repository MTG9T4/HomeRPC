import test from 'node:test';
import assert from 'node:assert/strict';
import { callerFor } from '../src/server.mjs';
import { validateConfig } from '../src/upstreams.mjs';
import { runs } from '../src/control.mjs';

test('wildcard HTTP and upgrades need an explicit token even with a forged local Host', () => {
  const bind = '0.0.0.0', token = 'a'.repeat(43);
  for (const cfg of [{ bind }, { bind, token: 'short' }, { bind: '::' }]) assert.throws(() => validateConfig(cfg));
  const cfg = validateConfig({ bind, token });
  const req = { headers: { host: 'localhost' }, socket: { localAddress: '192.0.2.1' } };
  assert.equal(callerFor(req, null, cfg), null);
  req.headers.authorization = 'Bearer ' + token;
  assert.equal(callerFor(req, null, cfg), 'remote');
  req.headers.origin = 'http://localhost';
  assert.equal(callerFor(req, null, cfg), null);
  req.socket.localAddress = '127.0.0.1';
  assert.equal(callerFor(req, null, cfg), 'local');
});

test('process identity requires a complete script path', () => {
  const path = process.execPath;
  assert.equal(runs('node "' + path + '"', path), true);
  assert.equal(runs('node ' + path + '.backup', path), false);
});
