# Changelog

## [0.4.1] - 2026-12-23

### Bug Fixes
* **Fixed unrelated episodes being marked as watched:** SynkWtch no longer copies a show's TVDB, TMDB, or IMDb ID into the episode ID field when an episode ID is missing. Previously, Silo could match that ID to a completely different episode from an unrelated show.
* **Fixed wrong movie and show matches:** When searching a target server by title, SynkWtch now rejects results with conflicting TMDB, TVDB, or IMDb IDs and requires a matching release year instead of matching on title alone.
* **Fixed large syncs leaving exports stuck as deferred:** Reduced batch size from 100 to 20 items, increased the per-batch time limit from 12 to 30 seconds, cached season episode lists for 10 minutes, and remembered missing items for 60 minutes. This stops large sync batches from timing out and hitting Silo's 5-retry limit.
* **Fixed duplicate watch history entries:** SynkWtch now tracks when a watch was pushed to another server and ignores the same watched item if it is pulled back within 5 minutes, preventing exported watches from being re-imported as extra entries.
* **Fixed playback events accidentally unmarking watched items:** Removing a watched status is now only sent when an item is explicitly marked unwatched. Starting or pausing playback at 0 seconds is ignored.

### Upgrade Note
* Update **all** connected Silo servers to **v0.4.1** before manually unmarking any previously mismatched episodes, so an older version does not sync them back.



## [0.4.0] - 2026-12-14

### Added
- **Unwatched state sync & reconciliation:** Propagates unwatched states cleanly and removes the `PullAndRelay` watched-resurrection condition so unwatched items are not re-applied by stale watched entries.
- **Intra-batch coalescing & outbound debounce:** Coalesces duplicate item events within a batch and applies a 4-second per-key outbound debounce before peer pushes.
- **External Postgres environment support:** Reads `PGHOST`, `PGPORT`, `PGUSER`, and `PGDATABASE` in `localdb.go` when querying local catalog rows.

### Fixed
- **Deferred state persistence on fan-out failure:** Updates `entries`, `remoteWatches`, `checkedLocal`, and `seenEvents` only after `fanOutNow` succeeds without error so failed pushes are not swallowed on retry.
- **HTTP-to-HTTPS redirect guard:** Adds a `CheckRedirect` guard in `siloclient` to reject silent `http://` to `https://` redirects.
- **Scoped negative caching & retry hardening:** Separates series vs. episode negative caches, rebuilds requests per attempt, retries `502`/`503`/`504` alongside `429`, batches disk state flushes, and bounds `seenEvents` and `/tmp/synkwtch.log`.
