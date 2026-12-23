# Protocol fixtures

Public data collected on 2026-12-23 UTC. Each HTTP fixture combines the Gamma market by slug, CLOB market information and CLOB market detail. Removed promotional text, event metadata and identifiers unrelated to the tests. The websocket fixtures group individual messages into arrays and keep two levels per side. They test decoding and ordering, not depth or fills.

| Prefix | BTC five-minute open, Unix seconds | Protocol | Observation |
| --- | ---: | --- | --- |
| legacy | 1794009600 | v1 | Resolved CTF |
| closed | 1798014300 | v2 | Resolved positions |
| overlap | 1798016100 | v2 | Subscription snapshot ahead of buffered changes, tick transition |
| open | 1798016400 | v2 | Snapshot then consecutive changes for both outcomes |

The optional network test reads two current public markets. On 23 December it verified 1798017000 and 1798017300 with four snapshots per market, 64 and 68 accepted changes respectively, and the delay flag enabled on both. These were brief samples. There was no authenticated feed or account access.

```sh
cargo test --locked --all-features --lib --tests
cargo test --locked --all-features --test nex public_windows -- --ignored --nocapture
```

## Integration notes

- Use [Gamma and CLOB protocol selection](https://docs.polymarket.com/migrate/polymarket-v2/api-integrations) through `Market::validate_clob` before choosing `token_id` or `position_id`. Limit the binary contract adapter to supported Polygon conditions. Reconcile timeouts by order hash. Test RPC operations against a mock only.
- Use a fresh client for each `subscribe_market_session` and `BookContinuity` per market and connection generation. Validate changes before grouping. On loss discard both books and recreate the subscription. The general-purpose legacy subscription still supports automatic reconnects. Its continuity across a disconnect is unknown.
- With feature `polybolt`, pass CLOB credentials and the Chainlink Data Streams username to `polybolt::Client`. Call `prices` with a provider-qualified subscription. An error invalidates previous state. The stream handles bounded backoff and terminates on credential, provider and policy refusals. Restrict transport logging in the host application. Raw control frames are never capture records. [Wire reference](https://ws-live-v2.polymarket.com/asyncapi.json)
- Private tests use synthetic frames, a local socket, mock RPC, disposable signers and [documented Data API v2 responses](https://docs.polymarket.com/api-reference/wallet/list-positions-for-a-user-or-market). A public market-only positions query received HTTP 403. Live entitlements, fills and chain writes remain unverified.

Order builder, lot rounding and related tests adapt Polymarket's [upstream Rust SDK](https://github.com/Polymarket/rs-clob-client-v2/commit/2a608db). This fork retains the proxy path, bounded parser and selective market subscriptions.
