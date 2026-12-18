# Security

Use GitHub's private vulnerability reporting feature under Security when enabled. If unavailable, ask the maintainers for a private channel in a public issue without disclosing details. Include a version, operating system, minimal offline reproduction and impact. Replace real credentials and addresses with fixtures. Never attach your data directory, tunnel route, provider URL, raw logs or signed transactions.

Keep the process on loopback. Any local process and permitted local web origins can spend your provider quota. Machine users with access to the data directory may read RPC credentials, tracked addresses and cached activity. Protect it with filesystem permissions. Do not expose it through a web server. Keep provider secrets out of source control, command lines and screenshots. Rotate exposed credentials with the issuer and restart.

Remote access increases risk. The wildcard listener uses cleartext HTTP and WebSocket. Use it only on a protected network with transport encryption, a firewall and a strong random token. Never expose it directly to the internet. A remote token permits RPC including submission of signed transactions. It does not authenticate the chain data. Treat upstream responses as untrusted and independently verify consequential results.

A tunnel URL is a bearer credential. Avoid shared clipboards and request-path logging. Rotate the tunnel token after exposure and update clients. The process never needs a wallet private key or seed phrase.
