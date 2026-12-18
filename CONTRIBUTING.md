# Contributing

Use Node.js 24 or later. Run `npm ci` and `npm test` in the checkout. The test suite uses temporary data directories, local fake providers and child processes. It should run without an account, credentials or a live chain. Keep network checks separate.

Open a focused pull request with the behavior change, reproduction, tests and relevant platform details. For routing changes, test batches, invalid parameters, rate limits, credential redaction and unavailable upstreams. Preserve the distinction between local administration, authenticated network clients and optional tunnel traffic. Use synthetic fixtures or public chain records with clear provenance.

Keep secrets, data directories, logs, machine paths and personal details out of diffs. Report security problems privately as described in SECURITY.md.
