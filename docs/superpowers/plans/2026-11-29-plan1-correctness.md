# Plan 1 — Metadata & Storage Correctness Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix every correctness bug that the exploration found in the metadata service and the storage nodes, so that the later plans (pipelining, placement, observability, console, chaos) build on a sound base.

**Architecture:**
- Liveness becomes leader-local soft state owned by the watcher, with a grace period whenever a node becomes leader.
- Repair becomes a leader tick loop driven entirely by FSM state. The in-memory job maps and channels go away.
- GC and block reports reuse the existing heartbeat piggyback channel.
- The storage disk store gets crash recovery, real capacity accounting, idempotent commit and per-block CRC verification on reads.

**Tech Stack:**
- Go 1.25
- hashicorp/raft
- bbolt
- gRPC/protobuf, generated with `buf generate` (uses remote plugins, so network access is needed)
- testify

**Spec:** `docs/superpowers/specs/2026-11-29-production-hardening-design.md` (Milestones 1 and 2)

**Follow-on plans** (written after this one lands, each against the code as it then is):
- Plan 2: pipelining (M3)
- Plan 3: topology and latency placement (M4)
- Plan 4: observability and mTLS (M5)
- Plan 5: console (M6)
- Plan 6: guarantees, chaos and bench (M7)
- Plan 7: deploy, Helm and docs (M8)

## Global Constraints

- The module path stays `github.com/satyam709/distributed-fs`. Generated code lives in `gen/proto/...`. Regenerate with `buf generate` and never hand-edit `*.pb.go`.
- FSM `Apply` must stay deterministic. No `time.Now()`, randomness or map-iteration-order-dependent output inside handlers. All timestamps travel in command payloads.
- Wire compatibility with old clusters is **not** required (fresh deploy). Proto field numbers can still only be added, never renumbered.
- Defaults:
  - `SuspectTimeout` = 10s
  - `DeadTimeout` = 30s
  - `WatcherInterval` = 5s
  - `RepairTickInterval` = 5s
  - `RepairJobTimeout` = 2m
  - `MaxRepairAttempts` = 8
  - `RepairRescanInterval` = 60s
  - `UploadLeaseTTL` = 1h
  - `DoneJobRetention` = 1h
  - `FullBlockReportInterval` = 10m
  - `DeleteBatchLimit` = 1000
  - Block size for CRC = 64 KiB
- Every new config field gets a `METADATA_*` or `STORAGE_*` env var, a JSON key, and validation that rejects values ≤ 0.
- Test commands:
  - `go test -race -count=1 -short ./...`
  - `go test -tags integration -race -count=1 -timeout 600s ./integration/...`
  - The Makefile's `integration-test` timeout gets raised to `600s` in Task 12.
- Commit after each task, with a conventional-commit message ending in the `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` trailer.

## Review Focus

1. **Leader failover while every storage node is healthy.** No node may be marked suspect or dead, and no replica may be evicted. Test: Task 2 unit test plus Task 12 integration test.
2. **Upload retry after a commit has already succeeded.** The client's retried PutChunk → CommitChunk with the same checksum must succeed. Test: Task 4 (FSM) plus Task 12 (integration).
3. **Storage node crashing mid-write, then restarting.** `tmp/` must be emptied, `usedSpace` must equal the sum of chunk file sizes, and a chunk file that was renamed but never indexed must be re-indexed. Test: Task 9.
4. **Deleting a file while one replica holder is dead.** The deleting chunk is purged once the remaining replica holders report it gone. When the dead node returns, its full report makes it delete the chunk. Test: Tasks 7 and 8.
5. **Re-uploading a name after deleting the old file.** Must be allowed: the name index entry is freed as soon as the delete is applied. Test: Task 4.

---

### Task 1: FSM value safety, explicit command IDs, snapshot version

**Files:**
- Modify:
  - `metadata/fsm/types.go`
  - `metadata/fsm/commands.go`
  - `metadata/fsm/fsm.go`
- Test:
  - `metadata/fsm/fsm_clone_test.go` (new)
  - `metadata/fsm/fsm_snapshot_test.go`

**Interfaces:**
- Produces:
  - `func (f FileRecord) Clone() FileRecord`
  - `func (c ChunkRecord) Clone() ChunkRecord`
  - `func (n NodeEntry) Clone() NodeEntry`
  - Every public getter (`GetFile`, `GetChunk`, `GetNode`, `GetFileChunks`, `ListFiles`, `GetFileByName`) keeps its signature but returns pointers to **clones**.
  - Handlers use new private `fileLocked(id)`, `chunkLocked(id)` and `nodeLocked(id)`, which return live pointers and must be called with the registry lock held.
  - `const SnapshotVersion = 2`
  - `MetadataFSMSnapshot.Version int \`json:"version"\``

- [ ] **Step 1: Write failing tests** in `fsm_clone_test.go`:
  - `TestGetChunk_ReturnsClone`: register 3 nodes, create a file with `chunk-1`, commit `chunk-1` on `[a,b,c]`. Do `c,_ := m.GetChunk("chunk-1"); c.Replicas[0]="x"`. Assert `m.GetChunk("chunk-1").Replicas[0] == "a"`.
  - `TestSnapshot_IsolatedFromEvict`: commit `chunk-1` on `[a,b,c]`, take `snap,_ := m.Snapshot()`, apply `CmdEvictChunkFromNode{chunk-1, a}`. Assert `snap.(*MetadataFSMSnapshot).ChunkRegistry["chunk-1"].Replicas` equals `[a,b,c]` and `Version == 2`.
  - `TestCommandIDs_Stable`: assert the explicit values `CmdRegisterNode==0, CmdDeregisterNode==1, CmdMarkNodeDead==2, CmdMarkNodeAlive==3, CmdUpdateNodeSpace==4, CmdCreateFile==5, CmdCommitFile==6, CmdDeleteFile==7, CmdCommitChunk==8, CmdEvictChunkFromNode==9, CmdMarkChunkLost==10, CmdCreateRepairJob==11, CmdUpdateRepairJob==12, CmdAddChunkReplica==13, CmdRegisterMetadataNode==14, CmdDeregisterMetadataNode==15`.
- [ ] **Step 2: Run** `go test ./metadata/fsm/ -run 'Clone|Isolated|CommandIDs' -v`. Expected: the first two FAIL.
- [ ] **Step 3: Implement.**
  - Replace `iota` with explicit numeric constants (the same values as above).
  - Add the `Clone` methods; they copy the `ChunkIDs`, `Replicas` and `Checksum` slices.
  - `Snapshot()` builds value maps with `Clone()` instead of `utils.DeepCopy` and sets `Version: SnapshotVersion`.
  - `Restore` rejects `Version > SnapshotVersion` and treats a missing version (0) as 1.
  - Rewrite every handler to take the registry write lock **once**, then use the `*Locked` accessors.
  - Copy-on-write for every slice mutation (evict builds a new slice).
  - This also fixes `handleCmdRegisterNode` mutating state without `nrMutex`.
  - Delete `utils.DeepCopy` if it ends up unused.
- [ ] **Step 4: Run** `go test -race ./metadata/...`. Expected: PASS, including the existing snapshot tests.
- [ ] **Step 5: Commit** `fix(fsm): return clones from getters, copy-on-write slices, explicit cmd ids, versioned snapshot`

### Task 2: Leader-local liveness with suspect state and revival

**Files:**
- Modify:
  - `metadata/watcher/node_watcher.go`
  - `metadata/fsm/types.go` (remove `NodeEntry.LastSeen`)
  - `metadata/fsm/fsm.go` (remove `UpdateLastSeen`; register no longer sets LastSeen)
  - `metadata/fsm/commands.go`
  - `metadata/server/node_handlers.go`
  - `metadata/app.go` (leadership loop)
  - `metadata/config.go`
- Test:
  - `metadata/watcher/node_watcher_test.go` (rewrite the affected cases)
  - `metadata/fsm/fsm_nodehandlers_test.go`

**Interfaces:**
- Consumes: Task 1 getters.
- Produces:
  - `CmdMarkNodeSuspect MetadataCmdType = 16`, with payload `CommandMarkNodeSuspect{NodeID string; UpdatedAt time.Time}`. It only transitions alive → suspect.
  - `NewNodeWatcher(f *fsm.MetadataFSM, p Proposer, r RepairTriggerer, cfg WatcherConfig) *NodeWatcher`, where `type WatcherConfig struct{ SuspectTimeout, DeadTimeout, Interval time.Duration; Now func() time.Time }`. A nil `Now` means `time.Now`.
  - `func (nw *NodeWatcher) Observe(nodeID string)`: records `lastSeen[nodeID] = Now()` in a watcher-owned `map[string]time.Time` guarded by a mutex. This replaces `UpdateLastSeen`.
  - `func (nw *NodeWatcher) OnLeadershipGained()`: sets `leaderSince = Now()` and clears `lastSeen`.
  - `func (nw *NodeWatcher) Sweep()`: exported so tests can call it directly.
  - `func (nw *NodeWatcher) LastSeen(nodeID string) (time.Time, bool)`: the console uses this in Plan 5.
  - The heartbeat handler calls `h.deps.Watcher.Observe(nodeID)`, then, if the FSM status is suspect or dead, proposes `CmdMarkNodeAlive`. If the node was **dead**, it sets the new field `HeartbeatResponse.request_full_report = true`; the proto change is in Task 8, and until then just propose alive.
  - `NodeConfig.DeadTimeout` is now used. `Validate` requires `WatcherInterval < SuspectTimeout < DeadTimeout`.

- [ ] **Step 1: Write failing tests** in `node_watcher_test.go`, driving a fake clock through `WatcherConfig.Now`:
  - `TestSweep_NoDeathDuringLeadershipGrace`: 3 alive nodes that were never observed. Call `OnLeadershipGained()` at t0. Sweep at t0+25s (less than DeadTimeout=30s, more than Suspect=10s). Assert only `CmdMarkNodeSuspect` was proposed and no `CmdMarkNodeDead`.
  - `TestSweep_ObservedNodeStaysAlive`: Observe at t0+29s, sweep at t0+31s. Assert no proposals for that node.
  - `TestSweep_SuspectThenDead`: never observed, leadership at t0. Sweep at t0+11s → suspect. Sweep at t0+31s, with the FSM now showing suspect → `CmdMarkNodeDead` plus `TriggerRepair(node)` called exactly once.
  - `TestFSM_MarkNodeSuspect_OnlyFromAlive`: applying suspect to a dead node leaves it dead.
- [ ] **Step 2: Run** `go test ./metadata/watcher/ ./metadata/fsm/ -v`. Expected: FAIL (the API doesn't exist yet).
- [ ] **Step 3: Implement.**
  - Sweep rules, with `seen = lastSeen[id]`, falling back to `leaderSince` when the node has never been observed:
    - alive and `now-seen > SuspectTimeout` → suspect
    - suspect or alive and `now-seen > DeadTimeout` → dead, then `TriggerRepair`
    - draining and dead nodes are skipped
  - In `app.go`'s leader loop, call `a.watcher.OnLeadershipGained()` **before** `registerInFSM()`. Also call it once in `Run` if this node is already leader.
  - The heartbeat handler always calls `Observe`. If the status is suspect or dead, it proposes `CmdMarkNodeAlive{UpdatedAt: time.Now()}`.
  - `RegisterNode` also calls `Observe`.
  - Update every `NewNodeWatcher` call site, including `metadata/server/node_handlers_test.go`, `chunk_handlers_test.go` and `integration/testutil`.
- [ ] **Step 4: Run** `go test -race ./metadata/...`. Expected: PASS.
- [ ] **Step 5: Commit** `fix(metadata): leader-local liveness with grace period, suspect state, revive on heartbeat`

### Task 3: Leader redirect addresses, bootstrap idempotency, startup and shutdown

**Files:**
- Modify:
  - `metadata/config.go`
  - `metadata/raft.go`
  - `metadata/app.go`
  - `metadata/server/metadata_handler.go`
- Test:
  - `metadata/config_test.go`
  - `metadata/raft_test.go` (new)
  - `integration/failover/metadata_failover_test.go` (add a case)

**Interfaces:**
- Produces:
  - `NodeConfig.GRPCAdvertise string \`json:"grpc_advertise"\``, env `METADATA_GRPC_ADVERTISE`.
  - `func (c NodeConfig) RaftAdvertiseAddr() string`: returns RaftAdvertise, or RaftAddr if that is empty.
  - `func (a *MetadataApp) AdvertisedGRPCAddr() string`: returns GRPCAdvertise; otherwise the bound address, with an unspecified host (`0.0.0.0`, `::`, empty) replaced by `os.Hostname()`.
  - `ApplyJSON` reads `raft_advertise` and `grpc_advertise`.

- [ ] **Step 1: Write failing tests:**
  - `TestNewRaftNode_BootstrapTwiceSucceeds` in `raft_test.go`: build a node with `Bootstrap=true` on a temp dir, shut it down, then build it again on the same dir with `Bootstrap=true`. Expected: no error.
  - `TestApplyJSON_ReadsAdvertise`: JSON with `raft_advertise` and `grpc_advertise` populates both fields.
  - `TestRedirectTrailer_UsesAdvertisedAddrs` in the failover suite: start a 3-node cluster whose RaftAddr is `127.0.0.1:0`-style with an explicit RaftAdvertise. Call `ListFiles` on a follower and assert the `x-leader-grpc-addr` trailer equals the leader's `AdvertisedGRPCAddr()`.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
  - `NewRaftNode`: bootstrap only when `raft.HasExistingState(logStore, stableStore, snapStore)` is false.
  - `registerInFSM` uses `RaftAddr: a.Config.RaftAdvertiseAddr()` and `GrpcAddr: a.AdvertisedGRPCAddr()`.
  - `Run` no longer fails when no leader appears within 10s. It logs, starts the gRPC server and workers anyway; handlers already return Unavailable or redirect.
  - The serve error check uses `errors.Is(err, grpc.ErrServerStopped)`.
  - `Shutdown`: stop the watcher, scheduler and reconciler first, then call `GracefulStop` with a 10s timeout that falls back to `Stop()`.
- [ ] **Step 4: Run** `go test -race ./metadata/... && go test -tags integration -race ./integration/failover/`. Expected: PASS.
- [ ] **Step 5: Commit** `fix(metadata): advertise addrs for redirects, idempotent bootstrap, resilient startup/shutdown`

### Task 4: Idempotent commits, validation, unique names, StatFile/ListFiles, linearizable reads

**Files:**
- Modify:
  - `proto/metadata/v1/metadata.proto`, then `buf generate`
  - `metadata/fsm/fsm.go`
  - `metadata/fsm/commands.go`
  - `metadata/server/file_handler.go`
  - `metadata/server/chunk_handlers.go`
  - `metadata/server/metadata_handler.go`
  - `client/internal/metadataclient/grpc.go`
  - `client/internal/metadataclient/mock.go`
  - `client/internal/service/download.go` (use StatFile)
  - `storage/server/storage_handler.go` (send size and file id)
- Test:
  - `metadata/fsm/fsm_filehandlers_test.go`
  - `metadata/fsm/fsm_chunkhandlers_test.go`
  - `metadata/server/file_handler_test.go` (new)

**Interfaces:**
- **Proto additions:**
  - `rpc StatFile(StatFileRequest) returns (GetFileResponse);` with `StatFileRequest{string file_name = 1;}`
  - `ListFilesRequest{string prefix = 1; int32 page_size = 2; string page_token = 3;}`
  - `ListFilesResponse{... ; string next_page_token = 2;}`
  - `CommitChunkRequest{...; int64 size = 5;}`
  - Fix the `ChunkInfo.replicas` comment to say "addresses of live replicas".
- **FSM:**
  - `nameIndex map[string]string` (filename → fileID) for files whose status is not deleted. It lives under `fiMutex` and is rebuilt in `Restore`. It is not snapshotted, because it can be derived.
  - `func (m *MetadataFSM) GetFileByName(name string) (*FileRecord, error)` now uses the index.
  - `func (m *MetadataFSM) ListFilesPage(prefix, after string, limit int, status FileStatus) ([]*FileRecord, string)`: sorted by name; `after` is an exclusive name cursor.
  - `CommandCommitChunk` gains `Size int64`, `FileID string` and `CommittedAt time.Time` (the handler sets `time.Now()`).
  - `ChunkRecord` gains `CommittedAt time.Time`, set on the first commit; Task 8 uses it.
- **Server:**
  - `func (h *MetadataServiceHandler) verifyLeader() error`: wraps `h.deps.Raft.VerifyLeader().Error()` and maps failure to a redirect.
  - `const maxPageSize = 1000`, `const defaultPageSize = 100`.

- [ ] **Step 1: Write failing FSM tests:**
  - `TestCommitChunk_IdempotentSameChecksum`: commit `chunk-1` with checksum `S` on `[a,b]`, then again with `S` on `[b,c]`. Expected: no error, replicas `[a,b,c]`.
  - `TestCommitChunk_RejectsDifferentChecksum`: the second commit with `S2` returns an error and the replicas are unchanged.
  - `TestCommitChunk_RecordsSize`: `Size: 4096` → `GetChunk().Size == 4096`.
  - `TestCommitChunk_RejectsWrongFile`: `FileID` mismatch → error.
  - `TestCommitChunk_UnknownNodeDropped`: `NodeIDs:["10.9.9.9:1"]` (no such address or ID) → replicas empty.
  - `TestCreateFile_RejectsDuplicateName`: a second create with the same `FileName` but a different ID → error containing `name already exists`.
  - `TestCreateFile_NameReusableAfterDelete`: create, delete, create with the same name → OK.
  - `TestCreateFile_RejectsDuplicateChunkIDsInRequest`: `ChunkIDs:["x","x"]` → error.
  - `TestCreateFile_RejectsChunkCountMismatch`: `FileSize=10, ChunkSize=4, ChunkIDs` of length 2 → error (expected `ceil(10/4)=3`). `FileSize=0` must have exactly 1 chunk.
  - `TestCommitFile_RejectsNonCreating`: commit a deleted file → error.
  - `TestListFilesPage`: names `a1, a2, b1`, prefix `a`, limit 1 → `[a1]`, cursor `a1`. The next page → `[a2]`, cursor `""`.
- [ ] **Step 2: Run** `go test ./metadata/fsm/ -v`. Expected: FAIL.
- [ ] **Step 3: Implement the FSM changes.**
  - Commit: if the chunk is complete with an equal checksum, union the replicas in sorted order of first appearance.
  - `normalizeReplicaNodeIDs` resolves addresses through a deterministic sorted scan and **drops** unresolvable entries.
  - Set `UpdatedAt` on file commit and delete. Give `CommandCommitFile` an `UpdatedAt` that the handler fills in.
- [ ] **Step 4: Proto and handlers.**
  - Edit the proto and run `buf generate`.
  - `StatFile` and `ListFiles` call `verifyLeader()`; so do `GetFile` and `GetChunkLocations`. `ListFiles` honours prefix and pagination.
  - `CreateFile` maps an FSM name collision to `codes.AlreadyExists`.
  - `CommitChunk` passes `Size` and `FileID`. The storage handler sends `FileId: fileId, Size: written`.
  - The client `GetFileByName` calls `StatFile` instead of `ListFiles`. `List` pages until `next_page_token == ""`.
  - Write `file_handler_test.go`: `TestListFiles_PrefixHonoured` and `TestStatFile_NotFound`, using an in-process single-node app via `integration/testutil`-style setup, or build a 1-node raft in the test with `raft.NewInmemTransport`.
- [ ] **Step 5: Run** `go test -race ./... -short`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(metadata): idempotent CommitChunk, unique names, StatFile, paged ListFiles, linearizable reads`

### Task 5: FSM-driven repair scheduler (tick loop, attempts, timeouts, lost chunks)

**Files:**
- Rewrite: `metadata/scheduler/repair_scheduler.go`
- Modify:
  - `metadata/fsm/fsm.go`
  - `metadata/fsm/commands.go`
  - `metadata/fsm/types.go`
  - `metadata/server/node_handlers.go`
  - `metadata/server/repair_handlers.go`
  - `metadata/app.go`
  - `metadata/config.go`
- Test: `metadata/scheduler/repair_scheduler_test.go` (rewrite)

**Interfaces:**
- **Types:**
  - `RepairJob` gains `NextAttemptAt time.Time` and `DispatchedAt time.Time`.
  - New status `RepairStatusLost RepairStatus = "abandoned"`.
- **Commands:**
  - `CmdPruneRepairJobs = 17`, payload `CommandPruneRepairJobs{Before time.Time}`. It deletes done and abandoned jobs with `UpdatedAt < Before`.
  - `CommandUpdateRepairJob` gains `NextAttemptAt` and `DispatchedAt`.
  - The handler sets `Attempts = old+1` itself whenever the status becomes failed. Payload Attempts is ignored.
- **FSM reads:**
  - `ActiveRepairCount(chunkID string) int`: pending plus in-progress.
  - `GetJobsByStatus` exists already.
  - `ListChunkIDs(status ChunkStatus) []string`, sorted.
- **Scheduler:**
  - `NewRepairScheduler(p Proposer, f *fsm.MetadataFSM, src, dst placement.PlacementStrategy, cfg SchedulerConfig) *RepairScheduler`, where `type SchedulerConfig struct{ ReplicationFactor, MaxAttempts int; TickInterval, JobTimeout, RescanInterval, DoneRetention time.Duration; Now func() time.Time }` and `Proposer` is `watcher.Proposer` (IsLeader and Propose).
  - Methods:
    - `Start(ctx)`
    - `Stop()`
    - `Tick()`: exported for tests
    - `TriggerRepair(nodeID string)`
    - `ScheduleRepairForChunk(chunkID string)`
    - `DispatchForNode(nodeID string) []fsm.RepairJob`
    - `OnJobComplete(jobID string, success bool, errMsg string) error` (the node-id parameter is removed)
  - The in-memory `pendingJobs`, `pendingJobsSet`, `jobs` channel and workers are removed.

- [ ] **Step 1: Write failing tests** (fake clock, recording proposer that also applies commands to a real FSM):
  - `TestSchedule_DeficitAccountsForActiveJobs`: RF=3, the chunk is live on `[a]`, and one pending job already targets `b`. `ScheduleRepairForChunk` creates exactly 1 job, targeting neither `a` nor `b`.
  - `TestDispatch_MarksInProgressOnce`: a pending job with source `a`. The first `DispatchForNode("a")` returns it and it becomes in-progress with `DispatchedAt` set. The second returns nothing.
  - `TestTick_TimesOutInProgress`: dispatched at t0. `Tick` at t0+2m1s → status failed, Attempts=1, `NextAttemptAt = now + 2s`.
  - `TestTick_RetriesFailedAfterBackoff`: a failed job with NextAttemptAt in the past while the chunk is still under-replicated → the job goes back to pending with a newly chosen source/target.
  - `TestTick_AbandonsAfterMaxAttempts`: Attempts=8 → status abandoned. If the chunk has 0 live replicas, `CmdMarkChunkLost` is also proposed.
  - `TestTick_RescanFindsUnderReplicated`: a complete chunk with 1 live replica and no jobs → after the RescanInterval elapses, a `Tick` creates 2 jobs.
  - `TestTick_NoopWhenNotLeader`: zero proposals.
  - `TestOnJobComplete_SuccessAddsReplica`: success → `CmdUpdateRepairJob(done)` plus `CmdAddChunkReplica(target)`.
  - `TestTick_PrunesOldDoneJobs`: a done job with UpdatedAt older than 1h → `CmdPruneRepairJobs` is proposed and the job disappears.
- [ ] **Step 2: Run** `go test ./metadata/scheduler/ -v`. Expected: FAIL.
- [ ] **Step 3: Implement.**
  - **Backoff:** `retryDelay(attempts) = min(2^attempts s, 60s)`.
  - **Tick order:**
    1. timeouts
    2. retries and abandons
    3. rescan if due
    4. prune if due
  - **Lost chunks:** chunks with no live replicas and no active jobs get `CmdMarkChunkLost`. That also happens in `ScheduleRepairForChunk` when live == 0.
  - **Heartbeat handler:** calls `DispatchForNode` and builds the instructions from the returned jobs.
  - **`ReportRepairResult`:** calls only `OnJobComplete`, which proposes the status itself. Errors map to gRPC codes: NotFound when the job is unknown, otherwise Internal.
  - **Startup:** the scheduler starts its ticker in `Start`. On leadership gain nothing special is needed, because state lives in the FSM.
  - **Wiring:** update `app.go` and all test call sites.
- [ ] **Step 4: Run** `go test -race ./metadata/... && go test -tags integration -race ./integration/meta_storage/ -run Repair`. Expected: PASS.
- [ ] **Step 5: Commit** `refactor(scheduler): FSM-driven repair tick loop with attempts, timeouts, abandon and lost-chunk marking`

### Task 6: Safe draining (copy before evict)

**Files:**
- Modify:
  - `metadata/scheduler/repair_scheduler.go`
  - `metadata/fsm/fsm.go` (liveness helper)
- Test: `metadata/scheduler/repair_scheduler_test.go`

**Interfaces:**
- Produces:
  - `func (m *MetadataFSM) ReplicaView(chunkID string) (ReplicaView, error)`, where `type ReplicaView struct{ Serving []NodeEntry; Sources []NodeEntry; Durable int }`:
    - **Serving:** alive or suspect replicas. Used by GetFile, GetChunkLocations and read paths.
    - **Sources:** alive, suspect or draining replicas. Valid repair sources.
    - **Durable:** the count of alive or suspect replicas. Counted toward RF.
  - This one helper replaces the ad-hoc status filters in `GetChunkLocations`, the `GetFile` handler, `excludeNode` and the reconciler.
  - `TriggerRepair(nodeID)`:
    - if the node is **dead**, evict it from every chunk, then schedule
    - if it is **draining**, do not evict; schedule with deficit = `RF - Durable`, using `Sources` as candidates
  - `OnJobComplete` success: after adding the target, if a draining node holds the chunk and `Durable ≥ RF`, evict the draining node. Its on-disk copy is removed later by reconciliation (Task 8 rule: a complete chunk not listed for the node and already at RF goes into `deletes`).

- [ ] **Step 1: Write failing tests:**
  - `TestDrain_OnlyReplicaIsSource`: the chunk lives on `[d]` with `d` draining, and RF=3 with alive nodes `a,b,c`. `TriggerRepair("d")` creates 3 jobs with source `d` and proposes no eviction of `d`.
  - `TestDrain_EvictAfterRF`: simulate 3 successful jobs, then assert `CmdEvictChunkFromNode{chunk, d}` is proposed.
  - `TestReplicaView_Classification`: one node in each status → the expected `Serving`, `Sources` and `Durable` values.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement** as described in Interfaces.
- [ ] **Step 4: Run** `go test -race ./metadata/...`. Expected: PASS.
- [ ] **Step 5: Commit** `fix(repair): draining nodes act as sources and are evicted only after RF is restored`

### Task 7: Garbage collection of deleted and abandoned files

**Files:**
- Create:
  - `metadata/gc/collector.go`
  - `metadata/gc/collector_test.go`
- Modify:
  - `proto/metadata/v1/metadata.proto`
  - `metadata/fsm/{types,commands,fsm}.go`
  - `metadata/server/node_handlers.go`
  - `metadata/app.go`
  - `metadata/config.go`

**Interfaces:**
- **Proto:** `HeartbeatResponse{...; repeated string delete_chunk_ids = 2;}`
- **Types:** `ChunkStatusDeleting ChunkStatus = "deleting"`.
- **`handleCmdDeleteFile`:**
  - Accepts complete **or** creating files.
  - Sets the file to deleted and removes its name from `nameIndex`.
  - Every chunk with replicas becomes deleting; chunks with no replicas are removed from the registry immediately.
  - If no chunks remain, the file record is removed too.
- **`handleCmdEvictChunkFromNode`:** if the chunk is deleting and its replicas become empty, remove the chunk. Then, if every chunk of the owning file is gone, remove the file record. Evicting a node that isn't in the replica list becomes a **no-op success** (idempotent) instead of an error.
- **FSM reads:**
  - `func (m *MetadataFSM) DeletionsForNode(nodeID string, limit int) []string`: deleting chunks that have `nodeID` in their replicas, sorted, at most `limit`.
  - `func (m *MetadataFSM) ExpiredUploads(before time.Time) []string`: file IDs in the creating state with `CreatedAt < before`, sorted.
- **Collector:**
  - `gc.NewCollector(f *fsm.MetadataFSM, p watcher.Proposer, cfg gc.Config) *gc.Collector`, where `Config{UploadLeaseTTL, Interval time.Duration; Now func() time.Time}`.
  - Methods: `Start(ctx)`, `Stop()`, `Tick()`. `Tick` proposes `CmdDeleteFile` for each expired upload.
- **Heartbeat handler:** fills `DeleteChunkIds: FSM.DeletionsForNode(id, DeleteBatchLimit)`.
- **Dead nodes:** `TriggerRepair` (dead node) already evicts the node from all chunks, including deleting ones, which purges them.
- **Repair interaction:** the scheduler's rescan and `ScheduleRepairForChunk` ignore chunks that are not complete.

- [ ] **Step 1: Write failing tests:**
  - **FSM `TestDeleteFile_MarksChunksDeleting`:** a complete file with 2 chunks on `[a,b]`. After delete, `DeletionsForNode("a",10)` returns both chunk IDs.
  - **FSM `TestEvict_PurgesDeletingChunkAndFile`:** evict `a` and `b` from both chunks → `GetChunk` gives `ErrChunkNotFound` and `GetFile` gives `ErrFileNotFound`.
  - **FSM `TestDeleteFile_CreatingWithNoReplicasPurgedImmediately`.**
  - **FSM `TestEvict_IdempotentWhenAbsent`.**
  - **Collector `TestTick_ExpiresAbandonedUploads`:** a creating file at t0, Tick at t0+61m → `CmdDeleteFile` is proposed and the file is gone, because it has no replicas.
  - **Collector `TestTick_KeepsFreshUploads`.**
  - **Scheduler `TestRescan_IgnoresDeletingChunks`.**
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement,** then run `buf generate` and wire the collector into `app.go` (`Start` in `Run`, `Stop` in `Shutdown`).
- [ ] **Step 4: Run** `go test -race ./metadata/...`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(metadata): garbage-collect deleted and abandoned files via heartbeat delete instructions`

### Task 8: Block reports and reconciliation driven by them

**Files:**
- Modify:
  - `proto/metadata/v1/metadata.proto`
  - `metadata/server/node_handlers.go`
  - `metadata/fsm/fsm.go`
- Rewrite: `metadata/reconcile/reconciler.go`
- Test: `metadata/reconcile/reconciler_test.go` (rewrite)

**Interfaces:**
- **Proto:**
  - `HeartbeatRequest{...; repeated string added_chunk_ids = 4; repeated string removed_chunk_ids = 5; bool full_report = 6; repeated string all_chunk_ids = 7;}`
  - `HeartbeatResponse{...; bool request_full_report = 3;}`
  - `RegisterNodeRequest.chunk_ids` is kept and treated as a full report.
- **Reconciler:**
  - The `WithStorageClient` app option and `HandlerDeps`' reconciler `Schedule` usage are removed along with the old reconciler API.
  - `reconcile.NewReconciler(f *fsm.MetadataFSM, p watcher.Proposer, s Scheduler) *Reconciler`, where `Scheduler` has `ScheduleRepairForChunk(string)`.
  - The `StorageClient`, `ReconcileDelay`, timers and `ThinStorageClient` are deleted. Deletes go out through heartbeat responses.
  - `func (r *Reconciler) ApplyIncremental(nodeID string, added, removed []string) (deletes []string)`
  - `func (r *Reconciler) ApplyFull(nodeID string, all []string) (deletes []string)`
- **Rules**, for every chunk ID the node reports holding:

  | FSM state of chunk | Action |
  |---|---|
  | unknown, or deleting | add to `deletes` |
  | complete, node not in replicas, checksum known | If the node is alive and Durable < RF: `CmdAddChunkReplica` (node revival restores replicas). Otherwise, for example a draining node whose copy was already evicted or a chunk already at RF: add to `deletes`. |
  | allocated (upload in flight) | ignore |
  | lost | `CmdAddChunkReplica` plus `CmdMarkChunkComplete` (new `CmdMarkChunkRecovered = 18`) |

  - **Removed (incremental), or absent from a full report** while the FSM lists the node: `CmdEvictChunkFromNode`, then `ScheduleRepairForChunk`.
  - **Full reports** only evict chunks whose FSM entry was committed before the report was generated. The storage node sends the report's generation time as a new field `int64 report_time_unix_ms = 8`, and the FSM chunk gets `CommittedAt time.Time`, set from a commit payload timestamp. This guard prevents evicting chunks committed in-flight.
- **Heartbeat handler:**
  - Runs `ApplyIncremental` when added/removed is non-empty, and `ApplyFull` when `full_report`.
  - Merges the returned deletes into `delete_chunk_ids`.
  - Sets `request_full_report` when it revived a dead node (Task 2 hook).

- [ ] **Step 1: Write failing tests** (one per row of the table, plus):
  - `TestApplyFull_EvictsMissingCommittedBefore`
  - `TestApplyFull_KeepsChunkCommittedAfterReport`
  - `TestApplyIncremental_RemovedEvictsAndSchedules`
  - `TestApplyFull_RevivedNodeRestoresReplica`
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement,** then run `buf generate`. `RegisterNode` calls `ApplyFull(node, req.ChunkIds)`, and the deletes are returned on the next heartbeat through a small leader-local `pendingDeletes map[string][]string` in the handler.
- [ ] **Step 4: Run** `go test -race ./metadata/...`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(metadata): block-report driven reconciliation (incremental + periodic full)`

### Task 9: Disk store crash recovery, capacity and idempotent commit

**Files:**
- Modify:
  - `storage/store/disk.go`
  - `storage/store/interface.go`
  - `storage/store/memory.go`
  - `storage/chunk/writer.go`
  - `storage/config.go`
  - `storage/cmd/main.go`
  - `integration/testutil/helpers.go`
- Test:
  - `storage/store/disk_recovery_test.go` (new)
  - `storage/chunk/writer_test.go`

**Interfaces:**
- **Store interface:**
  - `Rename(source, chunkId string) error` is replaced by `Commit(source, chunkId string, meta ChunkMeta) error`.
  - `TempDir(chunkId)` is renamed to `TempPath(chunkId string) (string, error)` and returns `<tmp>/<chunkId>.<uuid>.tmp`.
  - Adds `Recover() (RecoveryReport, error)`.
- **`ChunkMeta`:** `type ChunkMeta struct{ SHA256 []byte; Size int64; BlockSize int32; BlockCRCs []uint32 }`. Task 10 fills in the CRCs; Task 9 only passes SHA256 and Size.
- **`Commit` semantics:**
  - If a destination exists with an equal SHA256, remove the source and return nil (idempotent).
  - If it exists with a different hash, return `ErrChunkExists`.
  - Otherwise: fsync the source, check space under the lock (reserve), rename **outside** the lock, fsync the destination directory and any newly created shard directories, put the index entry, then add to `usedSpace`.
- **`Recover`:**
  - Delete everything in `tmp/`.
  - Walk the shard directories. A `.chunk` file without an index entry gets its SHA256 computed and is indexed.
  - An index entry without a file is deleted.
  - Set `usedSpace` to the sum of the sizes.
  - Return `RecoveryReport{TempRemoved, Reindexed, DanglingIndex int; UsedBytes uint64}`.
- **Capacity:**
  - `WithCapacityLimit(bytes uint64)` replaces the `WithTotalSpace` default of 4GiB.
  - `FreeSpace() = min(limit-used if limit>0, statfs(rootDir).Bavail*Bsize)`.
  - `STORAGE_CAPACITY_BYTES` env var, `capacity_bytes` JSON key (0 = disk-limited).
- **Chunk writer:** drops the per-frame fsync. `Finalize(expected []byte)` fsyncs once, then calls `store.Commit(path, id, ChunkMeta{SHA256: computed, Size: written})`.
- **`ChunkWriter.MaxSize`:** a write beyond `MaxChunkBytes` (64 MiB) returns `ErrChunkTooLarge`.

- [ ] **Step 1: Write failing tests** in `disk_recovery_test.go`:
  - `TestRecover_RemovesTempFiles`: create 2 files under `tmp/`, then Recover → `TempRemoved == 2` and `tmp/` is empty.
  - `TestRecover_ReindexesOrphanChunk`: write a `.chunk` file at `PathForChunk` without an index entry, then Recover → `Exists(id)` and `Verify(id)` returns `sha256(data)`.
  - `TestRecover_DropsDanglingIndex`: an index entry without a file → after Recover, `Exists(id)` is false.
  - `TestRecover_RestoresUsedSpace`: commit 3 chunks of 1000 bytes each, reopen a new DiskStore on the same dir, Recover → `Size() == 3000`.
  - `TestCommit_IdempotentSameHash` and `TestCommit_ConflictDifferentHash` (`ErrorIs ErrChunkExists`).
  - `TestTempPath_Unique`: two calls for the same chunk give different paths.
  - `TestCapacityLimit`: limit 2000, one 1500-byte chunk committed, then committing a second → `InsufficientSpace`.
  - Writer test `TestWriter_RejectsOversize`.
- [ ] **Step 2: Run** `go test ./storage/... -v -run 'Recover|Commit_|TempPath|Capacity|Oversize'`. Expected: FAIL.
- [ ] **Step 3: Implement.**
  - Update `memory.go` to match the interface.
  - `storage/cmd/main.go` and `testutil` call `ds.Recover()` before `node.Start()` and log the report.
  - `golang.org/x/sys/unix.Statfs` is fine; it is already an indirect dependency, so promote it.
- [ ] **Step 4: Run** `go test -race ./storage/... && go test -tags integration -race ./integration/meta_storage/`. Expected: PASS.
- [ ] **Step 5: Commit** `fix(store): crash recovery, statfs capacity, unique temp paths, idempotent commit without global-lock I/O`

### Task 10: Per-block CRC32C and read-path verification with quarantine

**Files:**
- Create:
  - `storage/store/chunkmeta.go` (encode/decode `ChunkMeta`)
  - `storage/store/chunkmeta_test.go`
- Modify:
  - `storage/chunk/writer.go`
  - `storage/chunk/reader.go`
  - `storage/store/disk.go`
  - `storage/server/storage_handler.go`
  - `storage/metaclient/client.go` (add `ReportCorruption`)
  - `storage/server/storage_handler_test.go`

**Interfaces:**
- **`chunkmeta.go`:**
  - `func EncodeChunkMeta(ChunkMeta) []byte`. Format, little-endian: magic `0xDF5C`, u8 version=1, 32B sha, i64 size, i32 blocksize, u32 n, n×u32 CRCs.
  - `func DecodeChunkMeta([]byte) (ChunkMeta, error)`. A legacy 32-byte value decodes to `{SHA256: v}` with no CRCs.
- **Index:** the index type stays `ChecksumIndexStore[[]byte]` and stores the encoded meta. `Verify(id)` still returns the SHA256.
- **`func (ds *DiskStore) Meta(id string) (ChunkMeta, error)`**, added to the `Store` interface.
- **`func (ds *DiskStore) Quarantine(id string) error`:** moves the file to `<root>/quarantine/<id>.<unixnano>`, deletes the index entry, decrements usedSpace and fires the change listener's `ChunkRemoved` (Task 11).
- **Writer:** keeps a running CRC32C (Castagnoli) per 64 KiB block; the last block may be partial.
- **Reader:** `NewChunkReader(id, store, frameSize)` keeps its signature. The frame size is rounded to a multiple of `BlockSize` when CRCs exist. `Next()` verifies each block's CRC and returns `ErrCorruptBlock{Index int}` on mismatch. With no CRCs (legacy), it verifies the whole-chunk SHA256 at EOF.
- **`GetChunk` handler:** on `ErrCorruptBlock`:
  1. return `status.Error(codes.DataLoss, ...)`
  2. `store.Quarantine(id)`
  3. asynchronously call `metaClient.ReportCorruption(ctx, {ChunkId, ReporterId: nodeID})`, with a 5s timeout

- [ ] **Step 1: Write failing tests:**
  - `TestChunkMeta_RoundTrip` and `TestChunkMeta_LegacyDecode`.
  - `TestWriter_RecordsBlockCRCs`: write 150 KiB → 3 CRCs that match `crc32.Checksum(block, castagnoliTable)`.
  - `TestGetChunk_CorruptBlockQuarantinesAndReports`: commit a chunk, flip one byte in the on-disk file, then call `GetChunk` → `codes.DataLoss`. `Exists(id)` becomes false. The mock meta client gets `ReportCorruption` within 2s.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.** Add `ReportCorruption` to `StorageMetadataClientInterface`, the real client and `MockMetaForNode`.
- [ ] **Step 4: Run** `go test -race ./storage/... && go test -tags integration -race ./integration/meta_storage/ -run Checksum`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(storage): per-block CRC32C, verified reads, quarantine and corruption reporting`

### Task 11: Storage heartbeat: block reports, delete instructions, bounded intake, server lifecycle

**Files:**
- Create:
  - `storage/service/journal.go`
  - `storage/service/journal_test.go`
- Modify:
  - `storage/service/heartbeat.go`
  - `storage/service/types.go`
  - `storage/store/disk.go` (change listener)
  - `storage/node.go`
  - `storage/config.go`
  - `storage/service/heartbeat_test.go`

**Interfaces:**
- **Change listener:** `type ChangeListener interface{ ChunkAdded(id string); ChunkRemoved(id string) }` in `storage/store`, set with `WithChangeListener(l)`. It fires after a successful Commit, Delete or Quarantine.
- **Journal** (`service.Journal`, which implements `store.ChangeListener`):
  - `Drain() (added, removed []string)`: sorted and deduplicated. An add followed by a remove nets to remove.
  - `Restore(added, removed []string)`: re-queues if sending a heartbeat failed.
- **`HeartbeatSender`:**
  - Construction: `NewHeartbeatSender(cfg HeartbeatConfig, client, ni NodeInfo, replicator, registerer, j *Journal, deleter ChunkDeleter)`, where `HeartbeatConfig{Interval, FullReportInterval time.Duration}` and `type ChunkDeleter interface{ Delete(id string) error }`.
  - Each beat sends the drained incremental changes. A full report (`all_chunk_ids` plus `report_time_unix_ms`) goes out every `FullReportInterval`, on the first beat after registration, and whenever `request_full_report` is set.
  - It runs `delete_chunk_ids` through `deleter.Delete`; `ChunkNotFound` counts as success. The journal reports the removal on the next beat.
- **Dropped repair jobs:** no goroutine per job. They are reported sequentially inside the beat loop, each with its own 5s timeout, and at most 32 per beat; the rest are left for metadata's job timeout.
- **`StorageNode.Stop` order:**
  1. stop the heartbeat
  2. `GracefulStop` with a `ShutdownTimeout` (default 15s), falling back to `Stop()`
  3. deregister
  4. replication manager
  5. dialer
  6. metadata client
- **gRPC server options:**
  - `grpc.MaxRecvMsgSize(8<<20)`
  - `keepalive.ServerParameters{Time: 30s, Timeout: 10s, MaxConnectionIdle: 5m}`
  - The existing enforcement policy stays.
- **Listener:** if anything in `Start` fails after `net.Listen`, the listener is closed.
- **`HeartbeatInterval`:** validated to be > 0.

- [ ] **Step 1: Write failing tests:**
  - `TestJournal_NetsAddThenRemove`
  - `TestJournal_RestoreAfterFailure`
  - `TestHeartbeat_SendsIncrementalAndPeriodicFull`: fake meta client, interval 10ms, full every 50ms. Within 200ms, at least one request has `FullReport=true` and one has `AddedChunkIds=["c1"]` after `journal.ChunkAdded("c1")`.
  - `TestHeartbeat_ExecutesDeletes`: the response carries `DeleteChunkIds:["c1"]` → `deleter.Delete("c1")` is called, and the next request has `RemovedChunkIds:["c1"]` (the fake deleter calls `journal.ChunkRemoved`).
  - `TestHeartbeat_RequestFullReport`: the response flag set → the next request is full.
- [ ] **Step 2: Run** `go test ./storage/service/ -v`. Expected: FAIL.
- [ ] **Step 3: Implement** and wire it in `node.go`. The node creates the journal and passes it to the DiskStore through an option before Recover; `cmd/main.go` and `testutil` construct it.
- [ ] **Step 4: Run** `go test -race ./storage/...`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(storage): incremental/full block reports, heartbeat delete execution, bounded job intake, graceful lifecycle`

### Task 12: End-to-end regression tests and docs touch-ups

**Files:**
- Create: `integration/meta_storage/lifecycle_test.go`
- Modify:
  - `integration/failover/metadata_failover_test.go`
  - `integration/meta_storage/replication_test.go` (remove the unconditional skip at :160, since the FSM-driven scheduler is now controllable)
  - `Makefile` (integration timeout 600s, add `-race`)
  - `docs/configuration.md` (new env vars)

**Interfaces:**
- Consumes everything above. Tests use `testutil.StartFullCluster` and `StartTestCluster`, and shorten the timeouts through `BuildMetaConfig`:
  - Suspect 1s
  - Dead 3s
  - Watcher 200ms
  - RepairTick 200ms
  - FullReport 1s
- Extend `BuildMetaConfig` with a `func(*metadata.NodeConfig)` variadic option.

- [ ] **Step 1: Write the tests:**
  - **`TestLeaderFailover_NoFalseNodeDeath`** (failover): 3 metadata + 3 storage nodes. Upload a 3-chunk file via the SDK, kill the leader, and wait for a new leader. For 5s (more than Dead), assert every storage node's status is alive on the new leader's FSM and every chunk still has 3 replicas.
  - **`TestDeadNodeRevival_RestoresReplicas`:** stop storage node 1's heartbeats (`node.Stop` without deregistering, through a new test hook `StopWithoutDeregister`) and wait until it is dead. Restart it on the same data dir and wait until it is alive. Assert its chunks are back in the replica lists or that repair reached RF with Durable ≥ 3.
  - **`TestDelete_ReclaimsStorage`:** upload, then delete. Within 10s every storage node's `store.List()` no longer contains the chunk IDs, and the FSM no longer has the file.
  - **`TestAbandonedUpload_Expires`:** with `UploadLeaseTTL=2s`, `CreateFile` without uploading → gone after 5s.
  - **`TestPutChunkRetryAfterCommit_Succeeds`:** call `PutChunkData` twice for the same chunk and data → both succeed.
  - **`TestReupload_SameNameAfterDelete`.**
- [ ] **Step 2: Run** `go test -tags integration -race -count=1 -timeout 600s ./integration/...`. Expected: PASS. If a test fails, use superpowers:systematic-debugging; never weaken the assertion.
- [ ] **Step 3: Run the full gate:**
  - `make fmt-check`
  - `golangci-lint run --build-tags=integration ./...`
  - `go test -race -count=1 -short ./...`

  Expected: clean.
- [ ] **Step 4: Commit** `test: regression coverage for failover liveness, revival, GC, retry idempotency`
