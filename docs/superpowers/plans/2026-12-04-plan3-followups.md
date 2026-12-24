# Plan 3 follow-ups

These are the minor and parked findings left after Plan 3 (the web management console with the geo map). The final whole-branch review triaged each one as safe to defer. Later plans pick them up.

The final fix wave already resolved these:
- live UI state going stale after the first snapshot: the hub now sends a full `cluster` frame whenever a poll changes anything
- metadata followers without a location: every metadata node registers its own entry with the leader
- a reconnect during an outage clearing the "backend unreachable" banner: snapshot and `cluster` frames carry `backend_available`
- `local-cluster.sh up` passing when a foreign process held a port
- `failed` repair jobs reported as finished: `failed` is retried, so only `done` and `abandoned` emit `repair_finished`

## Carry into Plan 5 (topology and latency-aware placement) first
- **RTT heatmap on the Nodes page.** The spec asks for it; it needs the RTT measurements Plan 5 adds (Ruling R3).
- **Pipeline order is inferred.** The map draws a chunk's chain in replica commit order. The server should record the per-hop pipeline order instead, so the arcs show the real chain.
- **Received geo is not validated on register.** `RegisterNode` and `RegisterMetadataNode` store the location verbatim. A NaN geo fails the register with Internal, and an out-of-range point reaches the map. Validate it as the config does (lat in [-90, 90], lon in [-180, 180]).

## Plan 6 (security and observability)
- **Throughput sparklines.** The spec's Prometheus-proxied sparklines were deferred with the metrics work (Ruling R3).
- **Login has no rate limit.** bcrypt makes each guess slow but nothing caps concurrent or repeated attempts.
- **No security headers.** Add `X-Frame-Options`/`frame-ancestors` and `X-Content-Type-Options: nosniff`.
- **SSE streams outlive the session.** An open `/api/events` stream keeps running after its cookie expires or the user logs out. Sessions are stateless, so logout is cookie-clear only (Ruling R11). SSE writes also have no write deadline, so a stalled reader holds a handler goroutine.

## Plan 7 (packaging)
- There is no `.dockerignore`, so the build context includes `node_modules`, `.local-cluster/` and `bin/`.
- `console/Dockerfile` was never built: there is no Docker on the dev VM. It was only read-checked.

## Later (performance)
- **`ChunkHealthCounts` scans every chunk on every poll.** The console polls every 2 s. Keep incremental counters in the FSM or cache the counts on the leader.
- **Uploads use 2x temp disk.** The handler stages the multipart file, then the SDK stages it again. An SDK variant that takes an `io.ReaderAt` or a path would remove one copy. Downloads also stage through a temp file (Ruling R2).
- **Oversized uploads are read before the 413.** Reject early from `Content-Length`, and expose the cap to the UI so it can refuse before sending.
- `ListRepairJobs("")` scans the job registry five times and sorts every job before applying the limit.

## Remaining minors from the task reviews
- **Metadata and admin API:**
  - Location JSON handling is duplicated in `metadata/config.go` and `storage/config.go`.
  - `MetadataNodeEntry` has no `Clone`; the `Geo` pointer is shared (safe today).
  - `AdminServiceHandler` builds an inner `MetadataServiceHandler` just for `verifyLeader`; move it to `*HandlerDeps`.
  - `ClusterStatus` reads the leader ID and the term at different times (cosmetic).
  - `TestListRepairJobs_AfterNodeKill` does not prove the job came from the kill (assert `CreatedAt` ≥ kill time).
  - leaderclient drops the last gRPC code after exhausted retries, so the console maps those errors to Unavailable itself (Ruling R9).
- **Console server:**
  - `context.Canceled` maps to 500.
  - The expired-cookie path is not tested through the `NewServer` guard (the clock is not injectable).
  - Logout sits behind the session check, so a stale cookie survives a console restart until the UI sees a 401.
  - Uploads: the explicit `name` is trimmed, so not strictly verbatim; tests miss the `MaxBytesError` 413 branch, a name field after the file, CR/LF filenames and CSRF on the file routes; a 502 message can leak temp paths.
  - `HEAD /api/files/{id}/download` runs a full download.
  - The SDK manifest dir is a fixed `/tmp/dfs-console` (shared between users, predictable path).
  - Early subscribers still get a `cluster: null` snapshot, now followed by a `cluster` frame after the first poll.
  - A single poll with more than 64 diff events (for example 200 repair jobs first seen at once) can still drop a healthy reader, which then reconnects and gets a fresh snapshot.
- **UI:**
  - A stale `GET /api/cluster` response can overwrite newer state (no sequence guard); `JSON.parse` in the SSE listeners has no try/catch; the event list uses index keys.
  - Overview capacity sums `free_space` across dead and draining nodes too.
  - The Nodes disk bar is scaled to the node with the most free space, as the API has no capacity field (Ruling R22).
  - Map: the file layout is fetched once per selection (stale after a repair); co-located pins overlap; the tooltip keeps a copy of the pin (stale status, orphaned on `node_removed`); two leader rings are possible when `leader` and `raft.leader_id` disagree; pins are tiny at 390 px and edge tooltips overflow; the layout-location fallback is untested; the picker flashes "No files found"; the topology data sits in the main bundle (lazy-load the map page).
  - Repairs: the merge prefers the store row even when it is older. Files: Next can land on an empty page. `bytes(1048575)` prints "1024.0 KiB"; the exact 60 s/3600 s boundaries are untested; there is no drain success notice and no upload cancel.
  - The 390 px layout and the map were judged from CSS only: there is no browser on the dev VM.
- **Scripts and tooling:**
  - `local-cluster.sh`: `CONSOLE_PASSWORD` is inherited by every child (use `env -u`); `down --wipe` deletes right after `kill -9` without waiting; argument combinations are not validated; `ours` cuts argv[0] at the first space (a repo path with spaces fails safe); ports are fixed; `-s 1` cannot upload with W=2.
  - The compose generator writes a new password hash on every run.
  - `make fmt-check` (`gofmt -l .`) still walks `console/web/node_modules`.
- **Integration tests:** the console poller's `leader_changed` loop should skip events whose `to` is empty.
