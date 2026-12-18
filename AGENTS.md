# Guide for AI coding agents

HomeRPC is a Solana RPC server that runs on the user's own computer. Use this guide when a user asks you to install it, start it or connect their app to it. To change HomeRPC itself, read [CONTRIBUTING.md](CONTRIBUTING.md) too.

You need to run commands on the same computer as the user's app. HomeRPC listens only on 127.0.0.1, so a cloud sandbox or a web chat cannot set it up for them.

## Rules

- Never ask for a wallet private key or seed phrase. HomeRPC does not need one.
- No API key is needed. If the user wants to add a provider of their own, have them type the key into the config file themselves. Do not ask for it in chat, print it or commit it.
- Keep `bind` at `127.0.0.1` unless the user asks for network access and has read [SECURITY.md](SECURITY.md).
- Ask before running `always`. It keeps HomeRPC running with no end and adds a login entry.
- Do not send a transaction to test the setup. The read in step 4 is enough.

## Install and start

1. Check Node.js with `node --version`. It must be 24 or newer. If not, ask the user before you install or upgrade it.
2. Install with one of these.
   - From npm: first run `npm view homerpc repository.url` and confirm that it names this repository. Then run `npm install -g homerpc`. The command is `homerpc`.
   - From a clone: run `npm ci` in the repository root. The command is `node homerpc.mjs`, run from that folder.
3. Run `homerpc check`, then `homerpc on`. A warning that the server is off is normal before `on`. Stop on a FAIL line and report it. `on` starts a background process and returns, so do not add `&` or keep the terminal open. It turns itself off after 12 hours. `homerpc on 48` sets another length, up to 72.
4. Offer the user `homerpc demo`, a short live check they can read themselves. Then confirm that the running server answers. The result is a slot number.

```sh
node -e "fetch('http://127.0.0.1:8899',{method:'POST',body:JSON.stringify({jsonrpc:'2.0',id:1,method:'getSlot'})}).then(r=>r.json()).then(console.log)"
```

## Connect the user's app

| Use | Address |
| --- | --- |
| HTTP requests | `http://127.0.0.1:8899` |
| WebSocket subscriptions | `ws://127.0.0.1:8899` |

1. Find where the app sets its RPC address. Search its environment files and code for `RPC_URL`, `RPC_ENDPOINT`, `WS_URL`, `clusterApiUrl`, `new Connection(`, `createSolanaRpc` and `api.mainnet-beta.solana.com`.
2. Show the user the lines you will change and note the old value, so it can be put back.
3. Set both addresses. With `@solana/web3.js` version 1, pass the WebSocket address yourself, because the library otherwise assumes the HTTP port plus one.

```js
const connection = new Connection('http://127.0.0.1:8899', { wsEndpoint: 'ws://127.0.0.1:8899', commitment: 'confirmed' });
```

4. Run the app's own read-only check or start it, then look at `homerpc status`.

An app in Docker, on a phone or on another computer cannot reach 127.0.0.1 on this machine. Do not change `bind` to work around that without asking the user.

## Get good speed

- Ask for many accounts with one `getMultipleAccounts` call, up to 100 keys. `getAccountInfo` calls sent at the same moment with base64 encoding are grouped for you. Calls that wait for each other are not.
- For one coin's trades, run `homerpc track <mint> --trades` and poll `homerpcTrades`. See "Follow trades without warming every transaction" in the README.
- Unrelated first-time reads share a small free quota, about 4 a second in all and about 1 `getTransaction` a second. Do not retry in a tight loop after HTTP 429. Wait, then slow down.

## Fix common problems

| What you see | What to do |
| --- | --- |
| `port 8899 is in use by another program` | Often a local `solana-test-validator`. Leave it running and set `HOMERPC_PORT=8898` for every homerpc command, then use that port in the app. |
| `homerpc is off on port 8899` | The time ran out or the computer restarted. Run `homerpc on`. |
| HTTP 429 or `busy` | The free quota is used up for now. Group reads, cut polling or add a provider whose terms allow the user's use. |
| `getAsset`, `searchAssets` or similar fail | HomeRPC has no asset index. These need a provider set as `fallback`. See the README. |
| Config edits have no effect | Run `homerpc off`, then `homerpc on`. |
| Something else | Read `homerpc.log` in the data folder: `.homerpc` in the home folder for an npm install, `data` in a clone. Remove addresses and keys before sharing it. |

## Stop or remove

`homerpc off` stops it. `homerpc always off` removes the login entry. To uninstall, run both, then `npm uninstall -g homerpc`. Ask before deleting the data folder, which holds the config and the saved transactions. Put the app's old RPC address back.

Tell the user when you are done: which address the app now uses, when HomeRPC turns itself off and how to undo the change.
