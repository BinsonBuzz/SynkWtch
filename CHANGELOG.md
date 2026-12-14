# Changelog

## [0.4.0] - 2026-12-14

### Added
- **Unwatched state sync & reconciliation:** Propagates unwatched states cleanly and removes the `PullAndRelay` watched-resurrection condition so unwatched items are not re-applied by stale watched entries.
- **Intra-batch coalescing & outbound debounce:** Coalesces duplicate item events within a batch and applies a 4-second per-key outbound debounce before peer pushes.
- **External Postgres environment support:** Reads `PGHOST`, `PGPORT`, `PGUSER`, and `PGDATABASE` in `localdb.go` when querying local catalog rows.

### Fixed
- **Deferred state persistence on fan-out failure:** Updates `entries`, `remoteWatches`, `checkedLocal`, and `seenEvents` only after `fanOutNow` succeeds without error so failed pushes are not swallowed on retry.
- **HTTP-to-HTTPS redirect guard:** Adds a `CheckRedirect` guard in `siloclient` to reject silent `http://` to `https://` redirects.
- **Scoped negative caching & retry hardening:** Separates series vs. episode negative caches, rebuilds requests per attempt, retries `502`/`503`/`504` alongside `429`, batches disk state flushes, and bounds `seenEvents` and `/tmp/synkwtch.log`.
