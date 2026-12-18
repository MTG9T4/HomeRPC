# HomeRPC

Run one Solana RPC endpoint on your computer for scripts, wallet research and small development projects. It shares duplicate reads, caches transactions in SQLite and checks single-address log streams against history to recover missed events. It uses external RPC services for chain data. It does not run a validator or sign transactions.

## Start from a clone

Install **Node.js 24 or newer** with npm on Windows, macOS or Linux. Use a standard build with `node:sqlite`, global WebSocket and fetch, AbortSignal, crypto and zlib. The only runtime package is `ws`. From the repository root run these commands.

```sh
npm ci
node homerpc.mjs init
node homerpc.mjs check
node homerpc.mjs on
node homerpc.mjs status
```

`init` is optional. It copies [the commented example](upstreams.example.json) to `data/upstreams.json` without overwriting an existing file. `check` makes short reads from your network. A warning that the server is off is expected before starting. Check for at least one passing HTTP upstream and a working socket. A FAIL sets exit code 1. No provider key is required.

Point your app at **http://127.0.0.1:8899** and **ws://127.0.0.1:8899**. Try this read from a second terminal.

```sh
node -e "fetch('http://127.0.0.1:8899',{method:'POST',body:JSON.stringify({jsonrpc:'2.0',id:1,method:'getSlot'})}).then(r=>r.json()).then(console.log)"
```

Run `node homerpc.mjs off` when done. You can use `npx homerpc on` from the installed checkout with npm's local package executable. If npm offers to download a different package, cancel and use the direct Node command.

| Command after `node homerpc.mjs` | Effect |
| --- | --- |
| `init` | Create the optional JSON configuration. Lines in the `_comments` array are explanatory. |
| `on [hours]` | Start a detached supervisor for 12 hours by default, range 0.1 to 72. Running it again extends the deadline without restarting. |
| `off` | Stop matching processes and clear the timer. Check status if process inspection fails. |
| `status` | Show local counters, end time, and optional tunnel readiness. |
| `check` | Probe DNS, HTTP, relay tip accounts, socket, listener and configured optional routes. One fallback read may be billable. |
| `track <mint> [hours]` | Warm a shared confirmed log subscription and transaction cache. Default 6 hours, maximum 168, up to five addresses. |
| `untrack <mint>` | End tracking. Other subscribers keep their stream. |

Set `HOMERPC_PORT` or `HOMERPC_DATA` consistently for all commands to change the port or data directory. Restart with `off` then `on` after editing configuration. The supervisor restarts failed children with backoff and writes logs in the data directory. Linux uses /proc and ps, macOS uses ps, and Windows uses PowerShell CIM and tasklist for process inspection.

## Coverage and limits

Standard JSON-RPC methods pass through when an upstream supports them. Examples include `getBalance`, `getSlot`, `getAccountInfo`, `getMultipleAccounts`, `getLatestBlockhash`, `getSignatureStatuses`, `getSignaturesForAddress`, `getTransaction`, `getProgramAccounts`, `simulateTransaction` and `sendTransaction`. HTTP batches are limited to 100 items and request bodies to 4 MiB. WebSocket supports shared logs, account, slot, program, root and signature subscriptions and their unsubscribe calls. Only single-address logs get gap repair. Whole-program subscriptions can lose events.

| Helius-compatible method | Local implementation and differences |
| --- | --- |
| `getTransactionsForAddress` | Walk signature pages and optionally fetch full bodies. Supports ascending or descending order, status, slot and block time filters. No token-account expansion. Up to 200,000 signatures for ascending order. Unavailable bodies are omitted. Index zero is preserved. Missing transactionIndex is null. Local pagination tokens are specific to this implementation. |
| `getPriorityFeeEstimate` | Percentiles of recent prioritization fees, with an active reference account when fees are all zero. Approximate, without a proprietary model. |
| `transactionSubscribe` | Confirmed logs plus body reads for 1 to 200 included accounts. Required and excluded account filters need JSON or jsonParsed. Queues can drop events under load. |
| `getTokenAccounts` | Mint required. Snapshot with optional owner filtering, page or address cursor. Total counts the returned page. Also rebuilds standard `getTokenLargestAccounts` from the snapshot. Snapshots exceeding 32 MiB are refused. |

There is **no uptime guarantee**, full DAS index, Enhanced REST API, staked sending or guarantee of complete history for arbitrary wallets. Without a fallback, indexed methods such as `getAsset`, `getAssetBatch`, `getAssetsByOwner` and `searchAssets` return errors. Large backfills are slow. Cold unique requests still consume upstream quota. Public rate limits are shared per IP. Follow each provider's terms. [Solana public endpoints](https://solana.com/developers/docs/references/clusters) are for development and may throttle or block traffic. Use dedicated infrastructure for production.

By default the HTTP pool includes Solana mainnet and [PublicNode](https://solana.publicnode.com/), plus two Jito send relays. The socket uses Solana mainnet. A signed send can reach multiple services. With preflight enabled, regular providers race first. Relays receive the transaction after success or as a last resort if no regular provider gave a verdict. With skipPreflight they race immediately. Set `"jito": false` to remove the default relays. Verify provider policies and data sharing before submitting anything.

## Optional routing

Leave `fallback` null for local answers and errors only. Busy single calls return HTTP 429. To use your own provider, set the following field in the private JSON file, replacing the example address. Put credentials in the URL or use the provider's header name and value in `headers`. Use HTTPS except for a loopback test server.

```json
{
  "fallback": {
    "url": "https://rpc.example.org/",
    "headers": {},
    "waitMs": 2000
  }
}
```

The default direct list is `getTransactionsForAddress`, `getAsset`, `getAssetBatch`, `getAssetsByOwner`, `searchAssets` and `getPriorityFeeEstimate`. Set `fallback.decline` to a list of read methods or `[]` to try local implementations first. Keep pagination on a single provider. The wait applies until dispatch. It does not time out a dispatched request. Holder snapshots and bulk walks have separate limits.

A configured fallback also receives unanswered items, including overload, unsupported methods, holder and internal failures. This can include an already signed send if there was no verdict. It never receives tracker controls, subscriptions or airdrop retries. Successful batch siblings and definitive RPC errors stay local. Ordinary RPC over a local socket follows the same rules. Provider diagnostics are withheld. A fallback attempt has a 15-second timeout and a 32 MiB response cap. Never point it back at this gateway. Inspect `fallback.forwarded`, `reasons`, `methods`, `failed` and `saturated` on /status. Counts measure attempts, not invoices.

### Read-only overflow presets

`overflow` defaults to `[]`. These routes take only busy or unanswered `getSlot`, `getBalance` and `getTransaction` calls before the optional fallback. They cannot receive writes, simulations, scans or background work. Choose a separate source you are authorized to use.

- `"overflow": [{"preset":"local-node","port":9900}]` uses a separate mainnet RPC node you operate on 127.0.0.1. Substitute its port.
- `"overflow": [{"preset":"solana-dev"}]` uses the Solana public mainnet endpoint for low-volume personal development. This requires replacing the regular defaults with a different primary. It is refused alongside either Solana public mainnet hostname. Never combine aliases to multiply quota.

Each lane must pass startup checks for mainnet genesis, finalized slot within 32 of the regular pool, a funded account, a known historical transaction and a missing signature returning null. Exhausted quota headers or failed probes reject the lane. Requests are spaced at least 1.1 seconds apart with one in flight. A missing body falls through. A runtime failure disables the lane until restart. Inspect `overflow` on /status. Passing samples cannot prove complete history or future capacity.

For custom primary providers use `"http": [{"name":"primary","url":"https://rpc.example.org/","rps":2,"history":true}]` and `"ws": ["wss://rpc.example.org/"]`. These add to defaults unless `replaceDefaults` is true. Set both lists when switching networks. Only mark reliable history sources as history capable. Other HTTP options include `only`, `except`, `methodRps`, `burst`, `dailyCap`, `maxInflight`, `windowSecs`, `methodMax`, `totalMax` and `relay`. A relay accepts only sends. Keep provider names and socket hostnames free of credentials.

## Launch night

Run `check`, start the service and run `track <mint>` as soon as the address is known, even before creation. The tracker shares the confirmed logs subscription, prioritizes new bodies and warms up to 1,000 existing signatures. It restores unexpired tracks on restart.

- Watch `hub.lanes.light.connected`, `lastMessageAgoMs` and `stalls`. Compare `socketCloses` by lane under `hub.socketCloses`. A stalled socket reconnects. `hub.silentFeeds` identifies a subscribed address when slots are fresh, live logs have stopped for at least 30 seconds and settled history shows missed activity. A quiet mint alone is insufficient. A live log or fresh subscription clears the warning.
- Check `hub.unbaselined`, `hub.backlog`, `hub.truncated`, `hub.unrecovered` and `hub.gaps`. Repairs are bounded. Repeated truncation, unavailable bodies and long disconnects can leave permanent gaps.
- Watch `pool.busy`, upstream `limited` counters, tracker `waiting` and fallback totals. Stop tracking addresses you no longer need.

### Local data

The transaction cache keeps recent confirmed bodies in memory and settled ones on disk with a 5 GiB target. The local methods are `homerpcTrack`, `homerpcUntrack`, `homerpcTracked` and `homerpcJournal`. Tracking also starts a best-effort trade journal for supported Pump curve and PumpSwap base-mint events. It cannot see trades omitted by both sources or reliably interpret unknown layouts.

```json
{"jsonrpc":"2.0","id":1,"method":"homerpcJournal","params":["<mint>",{"limit":100}]}
```

Pass `nextCursor` as `after` in the options after applying each page. Apply upserts and removals by mint, signature and ordinal. On an expired cursor reset the local view and replay. Amounts are decimal strings in raw units. Verify quote mint and commitment. Inspect `coverage.intervals`, `holes`, `moreHoles` and `trimmed` before inferring completeness. Confirmed trades can disappear. The journal retains up to ten mints with trimming near 30,000 signatures or 64 MiB of evidence per mint. Untracking leaves retained data readable.

## Optional remote access

Loopback is the default. For a protected private network only, set `bind` to `0.0.0.0` and set `token` to 32 to 256 random URL-safe characters. Requests arriving outside 127.0.0.1 must present an Authorization Bearer header on HTTP and WebSocket upgrade. No browser origins, local controls or /status are allowed remotely. Use a firewall and encrypted transport. Read [SECURITY.md](SECURITY.md) first.

Alternatively, keep loopback and install cloudflared separately. After `cloudflared tunnel login`, `tunnel-init <host>` creates a tunnel and DNS route in your account. Restart to activate. `copy-url` puts the secret socket URL on the clipboard using clip, pbcopy, wl-copy or xclip. `secret-url` writes only to a pipe for a trusted secret manager. `rotate-token` replaces the token. Restart and update all clients after rotation. Use HTTPS for POST with the same token path.

Tunnel HTTP callers must provide their own retry gateway. A declined or unanswered item returns HTTP 503 for the entire batch. Tunnel sockets receive errors directly. The local fallback and overflow routes do not serve tunnel requests. `tunnelDecline` replaces the default direct list for tunnel callers and `tunnelWaitMs` changes their pool wait. `tunnelHttp` and `handedBack` count hand-backs, without claiming the remote retry succeeded.

## Reproduce the offline benchmarks

```sh
npm test
node --no-warnings scripts/launch-bench.mjs
node --no-warnings scripts/launch-http-bench.mjs
```

For the HTTP benchmark first create a scratch folder and set both variables. In PowerShell use `$env:HOMERPC_DATA = (New-Item -Force -ItemType Directory data/bench).FullName` and `$env:HOMERPC_PORT = '18899'`. In a POSIX shell run `mkdir -p data/bench` and `export HOMERPC_DATA="$PWD/data/bench" HOMERPC_PORT=18899`.

One Windows run with Node 26.13.0 gave the following results. Both benchmarks use synthetic requests and no public RPC capacity.

| Workload | Cold | Warm |
| --- | --- | --- |
| 300 concurrent reads of six signatures | 300 correct, 6 upstream calls, 3.6 ms | 300 correct, 0 calls, 0.9 ms |
| 10 HTTP waves of 30 requests, 60 unique signatures, 30 ms mock latency | 300 correct, 60 calls, 499 ms | 300 correct, 0 calls, 89 ms |

Thirty cursor variants shared one older page. The gap fixture recovered three deliberately missed rows in three bounded repair passes. Timings depend on hardware, concurrency and cache state. These figures measure duplicate suppression and local overhead. Mainnet throughput depends on upstream capacity.
