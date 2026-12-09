# Plan 1 follow-ups

These are the minor and parked findings left after Plan 1 (metadata and storage correctness). Each was triaged by the final whole-branch review as safe to defer. Later plans pick them up. The final fix wave already resolved several: dispatch tokens, the conditional drain evict, persistent full-report requests, and integration-tagged lint in CI.

## Carry into Plan 2 (pipelining) first
- **DeleteFile pre-read:** during a new leader's catch-up window it can acknowledge a delete that never happened. Fix: drop the pre-read, always propose, and treat `ErrFileNotFound` as success.
- **`DispatchForNode` token:** it is derived from the pre-transition read. Re-read the job after the transition so the token is exact.
- **Heartbeat RPC timeout:** 10s, which is longer than the suspect window. Make it ≤ `Interval`.
- **Zero-byte uploads:** still rejected. The new `WriteChunk` path must support empty chunks.

## Repair / scheduler
- A retry closes an unneeded job as `done`, which is misleading wording.
- `MaxAttempts` applies per job, not per chunk. Document this.
- `GetJobsByStatus` returns an error that is never used.
- `lastRescan` is not reset when leadership is lost and regained between two ticks.
- Requests are dropped on leadership loss (the rescan recovers them).
- `requeue` labels a non-failure as `failed`.
- `stallReason`'s return type.
- A comment is needed saying suspect replicas count toward RF.
- A draining→dead→heartbeat node comes back alive and loses its drain intent. `RegisterNode` also resets draining to alive. Revisit with Plan 5's drain action.
- No handler-level test of a heartbeat from a draining node.

## GC / reconciliation
- `DeletionsForNode` and the rescan do an O(chunks) scan under the registry read lock. Add a per-node index before the scale and bench work in Plans 3 and 6.
- Report-derived deletes starve behind a full `DeletionsForNode` batch.
- Adoption ignores in-flight repairs, which leads to over-replication, and nothing trims surplus replicas.
- A repair that lands during a full report gets evicted. It heals on the next report.
- The server trusts client-supplied file and chunk IDs, so IDs can be reused after a purge, and adoption skips the checksum check. Harden this in Plan 4 with server-generated IDs or tombstones.
- A redundant full report is sent right after registration.
- Handler-side proposals (`reviveNode`, the full-report decision) are not gated by `Readiness` during catch-up.
- `Restore` takes the locks in `fi→cr` order. It is safe, but should match the other paths.

## Storage
- A corrupt (undecodable) index value is a dead end. Treat it as corruption.
- There is no retention policy for the quarantine directory. This is an ops item for Plan 7.
- A corruption report is sent even when quarantine fails.
- Duplicate-replacement accounting drifts after tampering.
- The corrupt-block index is imprecise on short reads.
- `usedSpace` is decremented twice after two failed bolt deletes.
- `forgetMissingLocked` doesn't free space when `lookupMeta` fails.
- `DiskStore.Delete` holds the store-wide lock during I/O.
- Shutdown can move on while a beat is still running.
- `docs/storage.md` names `checksums.bolt`, but the code uses `checksum.db`.
- Add a comment on the double fsync in `install`.

## Metadata misc
- Error wrapping is inconsistent (`errors.Join` vs `%w`).
- `Shutdown` ignores the ctx deadline.
- The redirect warning is noisy.
- `ErrChunkNotCommittable` maps to Aborted, which the client retries uselessly for lost chunks.
- `StatFile`'s not-found message names the file ID instead of the requested name.
- `ListFilesPage` is O(N) per page.
- `Validate()` calls `MkdirAll` as a side effect.

## Tests / tooling
- The `seen` assertion in `TestHeartbeat_RevivesSuspectAndDeadNodes` is vacuous.
- `twoChunkPayloads` sizing is fragile.
- `rune('0'+i)`.
- `reader_test` should defer `Close`.
- `storageSpec` style.
- The detached-ctx test doesn't prove detachment.
- The failover test's timing margin under `-race`.
- Older `meta_storage` tests use fixed IDs, so they fail with `-count>1`.
- The SDK's `BytesDone` can go backwards during parallel uploads.
