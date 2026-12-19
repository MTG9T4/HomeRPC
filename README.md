# HomeRPC

Run one Solana RPC endpoint on your computer for scripts, wallet research and small development projects. It shares duplicate reads, caches transactions in SQLite and checks single-address log streams against history to recover missed events. It uses external RPC services for chain data. It does not run a validator or sign transactions.

![HomeRPC compared with Helius Developer. Subscription per year: $0 against $588. Monthly usage cap: none against 10M credits. Account and API key: not needed against required. Re-reading a transaction: free from your disk against 1 credit each time. Runs on your computer against their cloud. Open source under MIT against closed. Best for bots, scripts and small apps. Paid Helius plans allow more requests per second and have more features. Prices from helius.dev on 18 December 2026. Not affiliated.](docs/homerpc-vs-helius.png)

## See it work

Get HomeRPC as described under Install, then run this in its folder.

```sh
node homerpc.mjs demo
```

This takes a few seconds and needs no wallet, key or sign-up. It starts HomeRPC with an empty temporary folder, makes about four public reads on Solana mainnet and shows you four things.

1. HomeRPC and Solana report the same current slot.
2. New slots arrive live.
3. Four reads of one transaction cost one call to Solana. The repeats come from your computer.
4. Twelve accounts asked for at once cost one call.

Try it with any transaction older than a minute: `node homerpc.mjs demo <signature>`. Each check prints PASS or FAIL. The code is in [src/demo.mjs](src/demo.mjs).

<!-- coin -->
## Coin

**$HOMERPC** on pump.fun. This is the only address.

```text
ETqqwCtLQqHCoH6bxKx4uCnDtzWW4PL3kphFi19Hpump
```

The coin is separate from the software. HomeRPC is free to use and does not need it.
<!-- /coin -->

## Install

You need **Node.js 24 or newer** on Windows, macOS or Linux. Use a standard build with `node:sqlite`, global WebSocket and fetch, AbortSignal, crypto and zlib. The only runtime package is `ws`.

You also need Git. Download HomeRPC, then run every command from its folder.

```sh
git clone https://github.com/MTG9T4/HomeRPC.git
cd HomeRPC
npm ci
node homerpc.mjs check
node homerpc.mjs on
```

No provider key is required. To update later, run `node homerpc.mjs off`, `git pull`, `npm ci` and `node homerpc.mjs on`.

**HomeRPC is not published on npm.** Do not install a package called `homerpc` from there. This repository is the only source.

**Let your AI agent do it.** If you use a coding agent that runs commands on your computer, paste this.

> Install HomeRPC from https://github.com/MTG9T4/HomeRPC on this computer. Follow AGENTS.md in that repository. Then point my Solana app at it and show me what you changed.

Settings, logs and saved transactions stay in `data/` in that folder. Git ignores it, so updates leave it alone.

`check` makes short reads from your network. A warning that the server is off is expected before starting. Check for at least one passing HTTP upstream and a working socket. A FAIL sets exit code 1. `node homerpc.mjs init` is optional. It copies [the commented example](upstreams.example.json) to `data/upstreams.json` without overwriting an existing file.

Point your app at **http://127.0.0.1:8899** and **ws://127.0.0.1:8899**. Try this read from a second terminal.

```sh
node -e "fetch('http://127.0.0.1:8899',{method:'POST',body:JSON.stringify({jsonrpc:'2.0',id:1,method:'getSlot'})}).then(r=>r.json()).then(console.log)"
```

Run `node homerpc.mjs off` when done.

| Command after `node homerpc.mjs` | Effect |
| --- | --- |
| `demo [signature]` | Prove on live mainnet data that it works. Uses its own temporary folder and leaves a running HomeRPC alone. |
| `init` | Create the optional JSON configuration. Lines in the `_comments` array are explanatory. |
| `on [hours]` | Start a detached supervisor for 12 hours by default, range 0.1 to 72. Running it again extends the deadline without restarting. |
| `off` | Stop matching processes and clear the timer. Check status if process inspection fails. |
| `always` | Keep HomeRPC on with no end, and start it at every login. See below. `always off` undoes it. |
| `status` | Show local counters, end time, login start and optional tunnel readiness. |
| `check` | Probe DNS, HTTP, relay tip accounts, socket, listener and configured optional routes. One fallback read may be billable. |
| `track <mint> [hours]` | Warm a shared confirmed log subscription and transaction cache. Default 6 hours, maximum 168, up to five addresses. |
| `untrack <mint>` | End tracking. Other subscribers keep their stream. |

Set `HOMERPC_PORT` or `HOMERPC_DATA` consistently for all commands to change the port or data directory. Restart with `off` then `on` after editing configuration. The supervisor restarts failed children with backoff and writes logs in the data directory. Linux uses /proc and ps, macOS uses ps, and Windows uses PowerShell CIM and tasklist for process inspection.

### Keep it always on

`node homerpc.mjs always` removes the time limit and adds one file that starts HomeRPC when you sign in. It needs no administrator rights and prints where the file is.

| System | File |
| --- | --- |
| Windows | `HomeRPC.cmd` in your Startup folder. A small window can show for a moment when you sign in. |
| macOS | `~/Library/LaunchAgents/homerpc.plist` |
| Linux | `~/.config/systemd/user/homerpc.service`. On a server nobody signs in to, also run `loginctl enable-linger`. |

`node homerpc.mjs off` stops it until the next login. `node homerpc.mjs always off` removes the file and gives a running HomeRPC 12 more hours. Run `always` again after moving the folder or Node.js. Expect normal background use of your network and of the free endpoints, more when you track a coin.

## Coverage and limits

Standard JSON-RPC methods pass through when an upstream supports them. Examples include `getBalance`, `getSlot`, `getAccountInfo`, `getMultipleAccounts`, `getLatestBlockhash`, `getSignatureStatuses`, `getSignaturesForAddress`, `getTransaction`, `getProgramAccounts`, `simulateTransaction` and `sendTransaction`. HTTP batches are limited to 100 items and request bodies to 4 MiB. WebSocket supports shared logs, account, slot, program, root and signature subscriptions and their unsubscribe calls. Only single-address logs get gap repair. Whole-program subscriptions can lose events.

| Additional method | Local implementation and differences |
| --- | --- |
| `getTransactionsForAddress` | Walk signature pages and optionally fetch full bodies. Supports ascending or descending order, status, slot and block time filters. No token-account expansion. Up to 200,000 signatures for ascending order. Unavailable bodies are omitted. Index zero is preserved. Missing transactionIndex is null. Local pagination tokens are specific to this implementation. |
| `getPriorityFeeEstimate` | Percentiles of recent prioritization fees, with an active reference account when fees are all zero. Approximate, without a proprietary model. |
| `transactionSubscribe` | Confirmed logs plus body reads for 1 to 200 included accounts. Required and excluded account filters need JSON or jsonParsed. Queues can drop events under load. |
| `getTokenAccounts` | Mint required. Snapshot with optional owner filtering, page or address cursor. Total counts the returned page. Also rebuilds standard `getTokenLargestAccounts` from the snapshot. Snapshots exceeding 32 MiB are refused. |

There is **no uptime guarantee**, full DAS index, Enhanced REST API, staked sending or guarantee of complete history for arbitrary wallets. Without a fallback, indexed methods such as `getAsset`, `getAssetBatch`, `getAssetsByOwner` and `searchAssets` return errors. Large backfills are slow. Cold unique requests still consume upstream quota. Public rate limits are shared per IP. Follow each provider's terms. [Solana public endpoints](https://solana.com/developers/docs/references/clusters) are for development and may throttle or block traffic. Use dedicated infrastructure for production.

By default the HTTP pool uses Solana mainnet plus two Jito send relays. The socket uses Solana mainnet. A signed send can reach multiple services. With preflight enabled, regular providers race first. Relays receive the transaction after success or as a last resort if no regular provider gave a verdict. With skipPreflight they race immediately. Set `"jito": false` to remove the default relays. Verify provider policies and data sharing before submitting anything.

### Opt in to PublicNode

PublicNode is off by default. Review its terms for your intended use first. To restore the previous secondary endpoint, replace the empty `http` array in `data/upstreams.json` with the following entry, keep `replaceDefaults` false and restart. If you already have custom entries, append just the object. This general endpoint can also receive signed sends.

```json
{
  "http": [
    { "name": "publicnode", "url": "https://solana-rpc.publicnode.com", "rps": 6, "methodRps": 6, "burst": 6, "history": false }
  ]
}
```

## Optional routing

Leave `fallback` null for local answers and errors only. Busy single calls return HTTP 429. To use a provider whose terms allow your use, set the following field in the private JSON file, replacing the example address. Put credentials in the URL or use the provider's header name and value in `headers`. Use HTTPS except for a loopback test server.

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

### Combine simultaneous account reads

On by default. Set `"combineAccounts": false` in `data/upstreams.json` and restart to turn it off. Local explicit base64 `getAccountInfo` calls with matching commitment, slice and minimum slot can share one `getMultipleAccounts` request for up to 100 distinct keys. Each reply keeps its ID and receives the group's context. Batches flush immediately. Independent requests wait about 2 ms alone, longer during a burst. Serial clients should use the native group directly.

This skips tunnel and LAN callers, configured fallback and eligible overflow paths. Use a source that supports both methods. A rejected or malformed group fails together, with a 16 MiB decoded response limit and no automatic burst of single retries. See `/status.accounts` for eligible reads, grouped keys, groups, singles and failures. The gain depends on concurrency and available quota. In one live mainnet run on 2026-12-18, 60 different accounts requested at once took 15.3 s in 60 calls without grouping and 0.19 s in one call with it. A lone read takes about 2 ms longer.

### Follow trades without warming every transaction

Run `node homerpc.mjs track <mint> [hours] --trades` or call local `homerpcTrack` with `[mint, {"trades":true}]`. Untrack first to change modes. This persists across restarts, skips the initial body queue and records supported live events. Individual `getTransaction` requests still work. Finalized scans spend spare capacity on gaps, oldest eligible slot first. A separate ordinary subscriber still gets its usual repairs.

Poll locally over HTTP or WebSocket with the same cursor rules as the journal.

```json
{"jsonrpc":"2.0","id":1,"method":"homerpcTrades","params":["<mint>",{"limit":100}]}
```

Drain `hasMore` before settling. Save `nextCursor` with your applied changes, pass it as `after` and keep polling even on empty pages. `finalizedThrough` covers only a contiguous verified interval from the current retained start. It can be null or retreat if new gaps appear. Recheck coverage on every poll, even when no payload changed. Replay from the start to refresh final positions and times. `tracking: false` means the retained view is no longer updating. Check `journal.tracked` in status for oldest hole age, scan errors and open holes.

### Budgeted local reads

`readRoutes` is empty by default. Use only a provider whose terms allow your use. This optional path serves local cache misses when the normal pool has no immediate capacity. It never handles signed sends, simulations, background work or tunnel requests. Example structure with deliberately unusable placeholders and illustrative costs only

```json
{
  "readRoutes": [{
    "url": "<private HTTPS mainnet URL>",
    "period": "YYYY-MM",
    "credits": 100,
    "rps": 1,
    "history": false,
    "costs": { "getGenesisHash": 1, "getSlot": 1, "getBalance": 2 }
  }]
}
```

Use a single account and URL per supported domain family (`alchemy.com`, `quiknode.pro`, `chainstack.com`). Aliases and reuse across HTTP, socket and fallback configurations are refused for these routes. The domain list is a configuration restriction, with no assurance about plan eligibility. Enter the current UTC month, worst-case per-attempt costs and a conservative rate for the most restrictive enabled method. Set `history` true and add a `getTransaction` cost only for an archive with JSON transaction support. Omit optional methods to disable them.

At startup HomeRPC charges for a mainnet and finalized lag check, plus an old transaction probe for archive reads. A failed check disables that route until restart. Among ready routes it favors low recent latency and a larger unspent share, saving archive capacity for history. A missing transaction falls through. See `readRoutes` on /status. `check` does not probe these keys.

**Use a provider-side hard stop and a dedicated allocation.** Set credits below your verified unused allowance. The local ceiling covers this data directory only. HomeRPC cannot see other use, variable billing or your provider's reset date. Never delete or roll back `data/read-credits.sqlite`. Each attempted read is debited before dispatch, including failures. The period expires without automatic renewal. Reconcile usage before entering a new month and restarting. Keep all keyed URLs private.

### Dense finalized history

Set `"denseHistory": true` to allow local `getTransactionsForAddress` pages with `transactionDetails: "full"`, explicit `commitment: "finalized"`, JSON encoding and version ceiling 0 or 1 to use whole blocks. The gateway needs at least 32 distinct uncached finalized signatures in the same known slot after filters. It requests full transactions with rewards and checks signatures, versions, errors, time and any known index. Position comes from the block array. Missing or suspect rows take the regular transaction path.

This can use much more bandwidth. The decoded cap is 128 KiB per wanted signature, up to 8 MiB per block, under a shared 60 MiB per 30 seconds with holder scans. In this mode scans reserve their full limit, run one at a time and do not retry automatically. A busy scan skips the block optimization. Block results stay on the current page and never enter the transaction cache. Inspect `denseHistory` in /status for attempts, useful blocks, bodies, skipped reads and charged bytes.
