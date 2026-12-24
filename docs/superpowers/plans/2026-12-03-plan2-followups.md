# Plan 2 follow-ups

These are the minor and parked findings left after Plan 2 (pipelined chain replication). The final whole-branch review triaged each one as safe to defer. Later plans pick them up.

The final fix wave already resolved these:
- hop-scaled ack timeouts, so a hung node is the one blamed
- the `--resume` dead end when only CommitFile is left
- the manifest leaked by a failed `UploadReader`
- recovery from a lost CreateFile response (`ErrNameTaken`)
- the check that RF ≤ `MaxChainLength`
- clock-based write generations
- the integration raft-port flake

## Carry into Plan 3 (topology and latency-aware placement) first
- **Per-hop ack timeouts are proportional only.** `pipeline.ChainAckTimeout(base, n) = base + (n-1)·base/2` assumes uniform hop latency. Latency-aware placement should derive the per-hop extension from measured RTT. At the 30s default, the sender takes 60s to give up on a hung node in a 3-node chain and 135s at RF 8.
- **Client and storage timeouts are coupled but not checked.** The blame ordering needs the client `PIPELINE_ACK_TIMEOUT` ≥ `STORAGE_PIPELINE_ACK_TIMEOUT`. That is documented, not enforced. Consider having metadata send the storage base to clients, for example in `CreateFileResponse`.
- **Chain order is placement order.** The pipeline runs `primary` and then `replicas` as metadata returned them. Plan 3 should order the chain by topology and latency, and `ReplacePipelineNode` should pick replacements the same way. Today it uses the same `SelectNodes` call, minus the excluded nodes.
- **Other `ReplacePipelineNode` errors stop the chunk.** Any error other than ResourceExhausted or NotFound (for example DeadlineExceeded) fails the chunk, even when the chain still has ≥ W nodes (`chunk_writer.go`). Treat such errors like ResourceExhausted when `len(chain) ≥ W`.
- **The upload guard is one-sided.** It rejects `MinWriteReplicas < 1` from the server but not `> ReplicationFactor`. `writeChunk` catches the latter later, with a less clear error.
- **The idle timer has a slow-disk edge case.** It can fire below an upstream stage whose window is full of packets waiting on that stage's slow local write. The result is an ABORTED write that blames no one. Revisit together with slow-node detection.

## Pipeline protocol and sender
- An error ack is marked `Final` when `ack.seqno == lastSeq` alone, not `unacked[0] == lastSeq` (`internal/pipeline/sender.go`). This is safe, because `Confirmed` needs an OK with a matching sha.
- `mapStatuses` keeps unknown or duplicate node IDs, so `Blamed()` could name a node outside the chain. Filter both `Confirmed` and `Blamed` to chain members.
- **Ruling R5:** a local marshal or size error on stream Send blames chain[0] as UNREACHABLE, as the brief's error contract requires. It is unreachable while IDs come from metadata. Consider returning a non-nil error for client-side `codes.Internal` and `ResourceExhausted` Send failures.
- Generations are wall-clock based, for the client (Ruling R14) and for repair, so they are exposed to the clock stepping backwards (NTP).

## Storage stage and repair
- `writeLocal` can Finalize a last packet that was already queued after teardown started. That leaves an orphan replica, or a STALE_GENERATION reply for a commit that stood. Fix: a non-blocking `done` check before finalize.
- A local write failure after a held downstream failure drops `dsFail` (`coordinator.go`).
- The receive goroutine briefly outlives `Serve`. The final review ran `-race -count=15`, which was clean. Keep a periodic high-count race run.
- **R7 temp copy:** R7 skips the free-space check for a chunk that is already stored, but the stage still writes a temp copy. On a genuinely full filesystem the retry therefore fails with ERROR. Verify the stream against the stored chunk instead.
- Write errors on non-last packets all map to ERROR; an out-of-space error could map to NO_SPACE. `logOutcome` logs at Info for every chunk on every node. Tests are noisy with BoltDB, ChunkWriter and PeerDialer console logs.
- The forwarded header is rebuilt field by field. Use `proto.Clone`, so that new header fields are not silently dropped.
- Repair retries deterministic failures (CONFLICT, size mismatch) through the full retry policy.
- Legacy SHA-only index entries have `Size 0`, so repairing them fails after the retries. This only matters if old data dirs are reused; Plan 2 assumes a fresh deploy. A job with an empty `TargetNodeID` fails as UNREACHABLE.
- `repair_test.go` waits 5s for the corruption report but 15s elsewhere, which is a flake risk.

## Metadata and config
- **RF=1 needs W lowered too.** With RF=1, `Validate` fails unless `METADATA_MIN_WRITE_REPLICAS` is also lowered. This is documented. The `Default()` clamp only runs from the unused `LoadFromJSON`, which also silently defaults W ≤ 0 without validating. Remove `LoadFromJSON` or make it validate.
- The CreateFile below-W message can end in "(<nil>)".
- The buf remote plugins are unpinned, so the `*.pb.go` headers drift between packages. Pin them in `buf.gen.yaml`.
- `NewRaftNode` error paths leak a raft instance or its transport. On the `BootstrapCluster` error path, the new bolt-store close can run under a live raft instance.

## Client
- `writeChunk` can end with a nil `lastErr` (every node OK but with the wrong sha), which prints "%!w(<nil>)".
- **Name-collision error labels:**
  - A name collision followed by a transient `learnQuorum` failure keeps the manifest. A later resume then reports `ErrUploadExpired` instead of `ErrNameTaken`.
  - An upload that is ours but expired within the CreateFile retry window is labelled `ErrNameTaken`. That is practically unreachable and harmless.
- There is no `created.FileID == m.FileID` check. The server keeps the client's ID today.
- **CLI `--resume` output:** it prints "Resuming…" before "no interrupted upload", and chunks skipped on resume show as "uploaded".
- Old manifests are never cleaned up. Add an age-based sweep.
- The progress callback runs under a mutex, which keeps `BytesDone` monotonic. Document this on `ProgressFunc`.
- There is no test for the manifest write-error path.
- **Downloads:**
  - There is no parent-directory fsync after the rename.
  - A missing `OutputDir` gives an opaque "failed to create temp file".
  - A `remoteName` of `""` or `"/"` resolves to a directory.
  - Rename-replace drops owner and group, replaces a symlink rather than writing through it, and overwrites a 0444 file that `os.Create` used to refuse.
  - Document these behaviours.
- **Test gaps:**
  - ctx cancellation during backoff
  - a local `WriteChunk` error
  - running out of attempts while the chain still has ≥ W nodes
  - `dfsclientconfig` env parsing and validation for `PIPELINE_*`
  - the download failure test covers only chunk failures
  - `TestDownload_KeepsExistingFileMode` does not pin the umask
  - the `UserCacheDir` fallback test needs a comment

## Tests and tooling
- `TestDispatch_TokenMatchesFSM` passes on the base code because it has no stale pending copy. `TestDeleteFile_TwiceSucceeds` could assert that `LastIndex` advances on the second delete.
- `heartbeatRPCTimeout(≤0)` returns ≤0. It is unreachable, because the ticker already rejects that interval.
- `TestPipeline_CommitWThenRepairToRF` asserts exactly W replicas right after the upload, as the plan requires. In theory that can race repair; a longer repair tick in that test would remove the window.
- `nextRaftAddr` probes ports from the ephemeral range. Callers that bypass `testutil.NewMetadataApp` get no retry on EADDRINUSE.
- Polish: `service_test.go` checks commit node IDs and SHA by length only. The `WriteChunkData` failure message can print `<nil>`.
- The root-level interview notes still describe PutChunk and ReplicateChunk.
