# Ledge9 Public Connectors (Rust)

Official connector services for Ledge9 Insight, using the Rust [Connector SDK](https://github.com/ledge9-team/ledge9-connector-sdk). The image contains no Python runtime. The SDK and this repository are built together from sibling checkouts.

## Gmail

The `gmail` connector implements mailbox scopes, bounded backfill and snapshots, history-based events, source-owner authorization, Gmail citations, connection management, draft creation, and policy-gated message sending.

Security and behavior retained from the Python implementation:

- OAuth read, compose, and send scopes are checked before operations.
- Access tokens are refreshed before expiry; revoked credentials return an authorization error.
- History cursors preserve the backfill fence and support full resync when Gmail expires a history cursor.
- Message text is capped at 200,000 characters and attachment metadata at 25 MiB.
- Send requires `allow_send_policy` and an idempotency key; duplicate keys are suppressed for the lifetime of the process.
- Connection state remains a JSON array compatible with the prior host and is atomically replaced with file mode `0600`.
- Errors and logs do not include OAuth credentials or Gmail response bodies.

The management API is internal-only and must be protected by `CONNECTOR_AUTH_TOKEN`. Persist `/data` on a private volume.

## Run locally

Check out `ledge9-connector-sdk` and `ledge9-public-connectors` as sibling directories, then run:

```sh
cargo run --manifest-path ledge9-public-connectors/Cargo.toml
```

Configuration comes from `CONNECTOR_HOST`, `CONNECTOR_PORT`, `CONNECTOR_AUTH_TOKEN`, and `CONNECTOR_STATE_FILE`. An optional `CONNECTOR_MANIFEST_FILE` points to a JSON registry for separately hosted connectors:

```json
{"connectors":{"calendar":"http://calendar-service:8081","jira":"http://jira-service:8082"}}
```

The host serves `/connectors/{kind}/...`, root protocol routes with `X-Connector-Kind`, `/health`, `/connectors`, and authenticated `POST /connectors/reload`.

## Container

The multi-architecture image `ghcr.io/ledge9-team/ledge9-public-connectors` is built from both sibling repositories. `docker-compose.yml` expects this checkout layout. Set `CONNECTOR_AUTH_TOKEN`, mount a persistent private volume at `/data`, and optionally mount a connector manifest.

## Tests

```sh
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

The Rust contract tests cover the SDK HTTP boundary, Gmail cursor compatibility, MIME parsing, and body bounds. External Google APIs are not contacted by tests.

## License

Apache-2.0
