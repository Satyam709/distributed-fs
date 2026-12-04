# Plan 2 — Pipelined Chain Replication Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the store-and-forward peer fan-out with HDFS-style pipelined chain writes. An upload ack must mean that every chunk is fsynced and checksum-verified on at least W replicas.

**Architecture:**
- **One RPC for every hop.** `StorageService.WriteChunk` is a bidi stream that every storage node serves as a pipeline stage. The client, upstream stages and repair sources all call it.
- **Stages.** A stage verifies each 64 KiB packet's CRC32C, then forwards it downstream and writes it locally at the same time, keeping a bounded window of packets in flight. It acks seqno *n* upstream once both the local write of *n* and the downstream ack of *n* are done. At the last packet it finalizes (fsync, SHA-256 check, `store.Commit`) before the final ack.
- **Client.** The client runs the sender side. When a node fails it asks metadata for a replacement with `ReplacePipelineNode`, bumps the generation and resends the chunk from offset 0. It then commits the nodes that finalized, and only if there are at least W of them. Metadata repairs the chunk up to RF asynchronously.
- **Repair** is a one-node pipeline.
- **Shared protocol code.** The wire-protocol client (packetizing, sliding window, ack bookkeeping, blame) lives in `internal/pipeline`, so the CLI/SDK and storage repair share it. The stage lives in `storage/pipeline`.

**Tech Stack:** Go 1.25, gRPC bidi streams, protobuf via `buf generate` (needs network), hashicorp/raft, bbolt, testify.

**Spec:** `docs/superpowers/specs/2026-11-29-production-hardening-design.md`, Milestone 3. Also folds in "Carry into Plan 2 first" from `docs/superpowers/plans/2026-11-30-plan1-followups.md`.

**Follow-on plans:**
- Plan 3: topology and latency-aware placement (M4)
- Plan 4: observability and mTLS (M5)
- Plan 5: console (M6)
- Plan 6: guarantees, chaos and bench (M7)
- Plan 7: deploy and docs (M8)

## Global Constraints

**Code generation**
- The module path stays `github.com/satyam709/distributed-fs`.
- Regenerate with `buf generate`. Never hand-edit `*.pb.go`.
- `buf lint` and `buf format --diff --exit-code` must stay clean. Use `// buf:lint:ignore <RULE>` the way the existing protos do.

**Wire format**
- Wire compatibility with old clusters is **not** required (fresh deploy).
- In messages that remain, fields are only added, never renumbered.
- RPCs and messages that this plan deletes (`PutChunk*`, `ReplicateChunk*`, `ReplicationService`) are deleted outright.

**FSM**
- FSM `Apply` stays deterministic: no `time.Now()`, randomness or map-order output in handlers. Timestamps travel in payloads.
- This plan adds no command type. The next free command number is 19, if one is ever needed.
- FSM rule rejections are sentinel errors mapped in `metadata/server/handler.go` `proposeErrorCode`. They are never `FailedPrecondition`, because the client treats that as a redirect.

**Decisions carried from Plan 1**
- `StorageNode.Stop()` does not deregister.
- Every chunk write goes through `store.Commit(source, id, ChunkMeta{SHA256, Size, BlockSize, BlockCRCs})`:
  - same content → idempotent success
  - different content → `ErrChunkExists`
  - concurrent commit → `ErrCommitInProgress`
- Reads verify the per-block CRC. A corrupt replica is quarantined and reported through `storage/corruption.Handler`.
- A repair result is credited only when its `target_node_id` and `dispatch_token` match the job's current target and dispatch count. This contract is kept unchanged.
- Leader-only reads use `verifyLeader`.

**Constants (exact values)**
- `pipeline.PacketSize = 64 << 10`. It equals `store.BlockSize`, but `internal/pipeline` must not import `storage/...`.
- `pipeline.DefaultWindow = 16` packets.
- `pipeline.DefaultAckTimeout = 30 * time.Second`.
- `pipeline.MaxChainLength = 8` (the receiving node plus at most 7 downstream).
- Metadata `DefaultMinWriteReplicas = 2`. Validation requires `1 ≤ MinWriteReplicas ≤ ReplicationFactor`.

**Configuration**
- Every new config field gets an env var, a JSON key and validation that rejects values ≤ 0:
  - `METADATA_MIN_WRITE_REPLICAS` / `min_write_replicas`
  - `STORAGE_PIPELINE_WINDOW` / `pipeline_window`
  - `STORAGE_PIPELINE_ACK_TIMEOUT` / `pipeline_ack_timeout`
  - client `PIPELINE_WINDOW` and `PIPELINE_ACK_TIMEOUT`

**Gates.** Every task ends with all of these green:
- `make fmt-check`
- `golangci-lint run --build-tags=integration ./...` (v2.15.0)
- `go test -race -count=1 -short ./...`
- `go test -tags integration -race -count=1 -timeout 600s ./integration/...`
- for proto tasks, also `buf lint`

**Commits**
- One commit per task.
- Conventional-commit message ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- No push or merge.

## Review Focus

1. **The client is cancelled or crashes mid-chunk.** Every stage in the chain must abort its temp file and release its generation claim. Nothing leaks. Test: Task 4 `TestStage_UpstreamCancelCleansUp`.
2. **A downstream node accepts the stream but never acks** (hung, not dead).
   - The stage stops reading upstream at `Window` outstanding packets.
   - After `AckTimeout` it blames that node as `UNREACHABLE`, so the client recovers instead of hanging until its own deadline.
   - Test: Task 4 `TestStage_WindowBoundsAndAckTimeout`.
3. **A chain that contains the receiving node itself, or the same node twice.** The stage rejects it with `InvalidArgument` and never dials itself; otherwise it would deadlock on its own generation claim. The client also deduplicates its chain. Tests: Task 4 `TestStage_RejectsSelfOrDuplicateInChain` and Task 6 `TestUploadChunk_DedupsChain`.
4. **CommitChunk applied, but its response was lost.** The retried pipeline run and CommitChunk must both succeed: commits are idempotent on the nodes and in the FSM. Test: Task 6 `TestUploadChunk_CommitRetryIdempotent`.
5. **Resuming after the local source file changed** (size or mtime). The upload must refuse with `ErrSourceChanged` rather than commit a mix of old and new chunks. Test: Task 8 `TestResume_SourceChanged`.

---

### Task 1: Plan 1 carry-overs

**Files:**
- Modify:
  - `metadata/server/file_handler.go` (DeleteFile)
  - `metadata/scheduler/repair_scheduler.go` (DispatchForNode)
  - `storage/service/heartbeat.go`
- Test:
  - `metadata/server/file_handler_test.go`
  - `metadata/scheduler/repair_scheduler_test.go`
  - `storage/service/heartbeat_test.go`

**Interfaces:**
- **`DeleteFile`:** no FSM pre-read. It always proposes `CmdDeleteFile` and maps `errors.Is(err, fsm.ErrFileNotFound)` to `{Success: true}`. The FSM already returns `ErrFileNotFound` for unknown and already-deleted files.
- **`DispatchForNode`:** after a successful transition, it re-reads the job with `rs.fsm.GetRepairJob(job.JobID)` and returns that copy. The local `job.Dispatches++` bookkeeping is deleted.
- **Heartbeat timeout:** `func heartbeatRPCTimeout(interval time.Duration) time.Duration` returns `min(10*time.Second, interval)`. The beat uses it instead of the `heartbeatTimeout` constant, which is deleted. *(Superseded in Plan 4, ruling R18: `min(10*time.Second, max(interval, 2*time.Second))`, so that a link slower than a short interval does not fail every beat.)*

- [ ] **Step 1: Write failing tests:**
  - `TestDeleteFile_UnknownIDProposesAndSucceeds`: use the existing single-node harness in `file_handler_test.go`. Delete an ID that never existed → success, and the raft log index advanced, so a command was proposed.
  - `TestDeleteFile_TwiceSucceeds`.
  - `TestDispatch_TokenMatchesFSM`:
    - `DispatchForNode("a")` returns job `j`.
    - `j.Dispatches == fsm.GetRepairJob(j.JobID).Dispatches`.
    - `OnJobComplete(RepairReport{JobID, TargetNodeID: j.TargetNodeID, DispatchToken: j.Dispatches, Success: true})` proposes `CmdAddChunkReplica`.
  - `TestHeartbeatRPCTimeout`:
    - `heartbeatRPCTimeout(3*time.Second) == 3*time.Second`
    - `heartbeatRPCTimeout(time.Minute) == 10*time.Second`
- [ ] **Step 2: Run** `go test ./metadata/server/ ./metadata/scheduler/ ./storage/service/ -run 'DeleteFile_|Dispatch_Token|HeartbeatRPCTimeout' -v`. Expected: FAIL.
- [ ] **Step 3: Implement** as described in Interfaces.
- [ ] **Step 4: Run the gates.** Expected: PASS.
- [ ] **Step 5: Commit** `fix: plan 1 carry-overs (DeleteFile always proposes, exact dispatch token, heartbeat timeout <= interval)`

### Task 2: Metadata write quorum, partial placement and ReplacePipelineNode

**Files:**
- Modify:
  - `proto/metadata/v1/metadata.proto`, then `buf generate`
  - `metadata/config.go`
  - `metadata/fsm/commands.go`
  - `metadata/fsm/fsm.go`
  - `metadata/server/handler.go`
  - `metadata/server/metadata_handler.go` (`HandlerDeps.MinWriteReplicas`)
  - `metadata/server/file_handler.go`
  - `metadata/server/chunk_handlers.go`
  - `metadata/app.go`
- Test:
  - `metadata/fsm/fsm_chunkhandlers_test.go`
  - `metadata/server/chunk_handlers_test.go`
  - `metadata/server/file_handler_test.go`
  - `metadata/config_test.go`

**Interfaces:**
- **Proto:**
  - `rpc ReplacePipelineNode(ReplacePipelineNodeRequest) returns (ReplacePipelineNodeResponse);`
  - `ReplacePipelineNodeRequest{string chunk_id = 1; string file_id = 2; repeated string exclude_node_ids = 3; int32 count = 4;}`, where `count ≤ 0` means ReplicationFactor.
  - `ReplacePipelineNodeResponse{repeated NodeInfo nodes = 1; int32 min_write_replicas = 2; int32 replication_factor = 3;}`
  - `CreateFileResponse` adds `int32 min_write_replicas = 3; int32 replication_factor = 4;`
  - Document on `ChunkPlacement` that the pipeline order is `primary` followed by `replicas`.
- **Config:** `NodeConfig.MinWriteReplicas int` with `json:"min_write_replicas"`, env `METADATA_MIN_WRITE_REPLICAS`, default `DefaultMinWriteReplicas = 2`. `Validate` requires `1 ≤ W ≤ ReplicationFactor`.
- **FSM:**
  - `CommandCommitChunk.MinReplicas int` with `json:"min_replicas,omitempty"`.
  - On the allocated → complete transition only: if `MinReplicas > 0 && len(normalized replicas) < MinReplicas`, return the new sentinel `ErrTooFewReplicas` and change nothing.
  - Re-commits of complete chunks are unaffected.
  - `proposeErrorCode` maps `ErrTooFewReplicas` → `codes.ResourceExhausted`.
- **`CommitChunk` handler:** passes `MinReplicas: h.deps.MinWriteReplicas`.
- **`CreateFile`:**
  - Uses the placement result even when `SelectNodes` returns fewer than RF nodes with an error, as long as it has at least W nodes.
  - With fewer than W nodes it returns `codes.ResourceExhausted`, with a message naming have/need.
  - Fills `min_write_replicas` and `replication_factor`.
- **`ReplacePipelineNode`** (in `chunk_handlers.go`):
  - Calls `verifyLeader`.
  - Errors:
    - chunk unknown, chunk deleting, or owning file not `creating` → `NotFound`
    - `chunk.FileID != file_id` → `InvalidArgument`
  - Candidates are `GetLiveNodes()` minus `exclude_node_ids`. It asks `TargetPlacement.SelectNodes(live, chunkID, file.ChunkSize, min(count, RF), excluded...)` and returns whatever came back.
  - Zero nodes → `ResourceExhausted`.
  - It makes no proposals.

- [ ] **Step 1: Write failing tests:**
  - **FSM `TestCommitChunk_RejectsBelowMinReplicas`:** `MinReplicas: 2`, `NodeIDs: [a]` → `ErrorIs ErrTooFewReplicas`, and the chunk is still allocated.
  - **FSM `TestCommitChunk_MinReplicasIgnoredOnRecommit`:** complete on `[a,b]`, then recommit with the same checksum on `[c]` and `MinReplicas: 2` → OK, and the replicas are `[a,b,c]`.
  - **Handler `TestCreateFile_PartialPlacementAtLeastW`:** 2 live nodes, RF=3, W=2 → OK. Each placement has 2 nodes, `min_write_replicas == 2` and `replication_factor == 3`.
  - **Handler `TestCreateFile_BelowWResourceExhausted`:** 1 live node → `codes.ResourceExhausted`.
  - **Handler `TestReplacePipelineNode_ExcludesAndCounts`:** 4 live nodes `a..d`, exclude `[a,b]` with count 1 → one node from `{c,d}`. With count 0 → 2 nodes (all that is left).
  - **Handler `TestReplacePipelineNode_NoCandidates`:** exclude every node → `ResourceExhausted`.
  - **Handler `TestReplacePipelineNode_NotUploading`:**
    - a complete file → `NotFound`
    - an unknown chunk → `NotFound`
    - a wrong `file_id` → `InvalidArgument`
  - **Handler `TestCommitChunk_BelowWResourceExhausted`.**
  - **Config `TestValidate_MinWriteReplicas`:** 0 and RF+1 are rejected; env and JSON are read.
- [ ] **Step 2: Run** `go test ./metadata/... -run 'MinReplicas|PartialPlacement|BelowW|ReplacePipelineNode|MinWriteReplicas' -v`. Expected: FAIL.
- [ ] **Step 3: Implement.** Run `buf generate`, wire `MinWriteReplicas` through `app.go` into `HandlerDeps`, and update the test call sites of `HandlerDeps`.
- [ ] **Step 4: Run the gates** plus `buf lint`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(metadata): write quorum W, partial placement, ReplacePipelineNode`

### Task 3: `internal/pipeline` — the WriteChunk wire protocol and sender

**Files:**
- Modify: `proto/storage/v1/storage.proto`, then `buf generate`
- Create:
  - `internal/pipeline/packet.go`
  - `internal/pipeline/status.go`
  - `internal/pipeline/sender.go`
- Test:
  - `internal/pipeline/packet_test.go`
  - `internal/pipeline/sender_test.go`

**Interfaces:**
- **Proto (additive):**
  - `NodeInfo{string address = 1; string node_id = 2;}`
  - In `StorageService`: `rpc WriteChunk(stream WritePacket) returns (stream WriteAck);`, with lint ignores for the standard request and response names.
  - `WritePacket{oneof packet {WriteHeader header = 1; DataPacket data = 2;}}`
  - `WriteHeader{string chunk_id = 1; string file_id = 2; uint64 generation = 3; repeated NodeInfo downstream = 4; int64 expected_size = 5; bytes expected_sha256 = 6;}`
  - `DataPacket{int64 seqno = 1; int64 offset = 2; bytes data = 3; uint32 crc32c = 4; bool last = 5;}`
  - `WriteAck{int64 seqno = 1; repeated NodeWriteStatus statuses = 2;}`
  - `NodeWriteStatus{string node_id = 1; WriteStatus code = 2; bytes sha256 = 3; string message = 4;}`
  - `enum WriteStatus` values:
    - `UNSPECIFIED = 0`
    - `OK = 1`
    - `ABORTED = 2`
    - `ERROR = 3`
    - `CHECKSUM_MISMATCH = 4`
    - `NO_SPACE = 5`
    - `CONFLICT = 6`
    - `STALE_GENERATION = 7`
    - `UNREACHABLE = 8`

    Each value is prefixed `WRITE_STATUS_`.
- **Protocol rules.** Document these in the proto comments. They bind Tasks 4 and 6.
  - **Stream shape:** the first message is the header. Then come data packets with `seqno` 0, 1, 2…, `offset` equal to the bytes already sent, and `1 ≤ len(data) ≤ PacketSize` except on the `last` packet, which may be empty. An empty chunk is a single packet with seqno 0, empty data and `last=true`.
  - **Acks:** one ack per seqno, in order, carrying statuses for this node and then everything downstream in chain order. `OK` on a non-final ack means the node wrote the packet. `OK` on the final ack (the seqno of the `last` packet) means the chunk is committed, and `sha256` is set.
  - **Error acks:**
    - An error ack carries the failing node's status (`ERROR`, `CHECKSUM_MISMATCH`, `NO_SPACE`, `CONFLICT` or `STALE_GENERATION`).
    - A stage reports `UNREACHABLE` for its first downstream node when that stream broke or did not ack within AckTimeout.
    - Upstream nodes report `ABORTED` for themselves. Nodes downstream of the failure are omitted.
    - After an error ack the sender stops and the stream ends.
    - Its seqno is the packet in progress, or −1 when the failure preceded data.
  - **Blame:** `ERROR`, `CHECKSUM_MISMATCH`, `NO_SPACE`, `CONFLICT`, `STALE_GENERATION` and `UNREACHABLE` blame the node they name. `OK` and `ABORTED` never do.
- **`packet.go`:**
  - Constants: `PacketSize`, `DefaultWindow`, `DefaultAckTimeout`, `MaxChainLength` (values in Global Constraints).
  - `func CRC(data []byte) uint32` (CRC32C Castagnoli).
  - `type Source interface{ Next() (data []byte, last bool, err error) }`
  - `func BytesSource(data []byte) Source`: yields `PacketSize` slices, and one empty last packet for empty data.
- **`status.go`:**
  - `type Node struct{ ID, Addr string }`
  - `type NodeStatus struct{ Node Node; Code pb.WriteStatus; SHA256 []byte; Message string }`
  - `func Blames(c pb.WriteStatus) bool`
  - `type Result struct{ Statuses []NodeStatus; Final bool }`: `Statuses` comes from the last ack received, mapped to chain `Node`s by ID; `Final` means the final ack was received.
  - `func (r Result) Confirmed(sha []byte) []Node`: `Final`, `OK` and an equal SHA.
  - `func (r Result) Blamed() []Node`
  - `func (r Result) Err() error`: nil only if every chain node is confirmed. It is used for logging.
- **`sender.go`:**
  - `type Header struct{ ChunkID, FileID string; Generation uint64; Size int64; SHA256 []byte }`
  - `type Options struct{ Window int; AckTimeout time.Duration }`: zero values mean the defaults.
  - `func Send(ctx context.Context, c pb.StorageServiceClient, chain []Node, h Header, src Source, o Options) (Result, error)`:
    - `c` reaches `chain[0]`, and the header's `downstream` is `chain[1:]`.
    - A send goroutine keeps at most `Window` unacked packets (the data queue). A receive goroutine pops the ack queue and checks that `ack.seqno` equals the oldest unacked seqno.
    - The returned error is non-nil only for ctx cancellation, a `src` error, or an invalid chain (empty, longer than MaxChainLength, or with duplicate IDs).
    - Every remote failure is reported in `Result`:
      - an error ack, as-is
      - a broken stream with no error ack, an ack timeout or an out-of-order ack: synthesize `UNREACHABLE` for `chain[0]`
    - The stream's context is cancelled on every return path.

- [ ] **Step 1: Write failing tests.** In `sender_test.go`, run a fake `StorageServiceServer` over `bufconn` whose WriteChunk behaviour each test scripts.
  - `TestBytesSource_Boundaries`: sizes `0, 1, 65536, 65537, 150*1024` give packet counts `1, 1, 1, 2, 3`. Only the final packet has `last`, and the concatenation equals the input.
  - `TestSend_HappyPath3Nodes`: the fake records the header and packets and acks each one with OK for `[n1,n2,n3]`. The final ack carries the SHAs.
    - The header has `downstream == [n2,n3]` and `generation == 7`.
    - Every packet's `crc32c == CRC(data)` and the offsets are contiguous.
    - `Confirmed(sha)` has 3 nodes and `Blamed()` is empty.
  - `TestSend_EmptyChunk`: one packet, seqno 0, empty data, `last` set.
  - `TestSend_WindowBound`: the fake reads but never acks. Within 1s it has received exactly `Window=4` packets, and it still has 4 after another 200ms. With `AckTimeout=500ms`, Send returns `Blamed() == [n1]` (`UNREACHABLE`) and a nil error.
  - `TestSend_ErrorAckBlamesNamedNode`: the fake sends `seqno 2: [n1 ABORTED, n2 UNREACHABLE]` → `Blamed() == [n2]` and `Final == false`.
  - `TestSend_PartialFinal`: the final ack is `[n1 OK, n2 OK, n3 CHECKSUM_MISMATCH]` → `Confirmed` is `[n1,n2]` and `Blamed` is `[n3]`.
  - `TestSend_BrokenStreamBlamesFirst`: the fake returns `codes.Unavailable` after 3 packets → `Blamed() == [n1]`.
  - `TestSend_RejectsDuplicateChain`.
  - `TestSend_CtxCancelReturnsError`.
- [ ] **Step 2: Run** `go test ./internal/pipeline/ -v`. Expected: FAIL.
- [ ] **Step 3: Implement.** Add the `WriteChunk` method to the storage proto now, then run `buf generate`. Because the handler doesn't exist yet, the generated `UnimplementedStorageServiceServer` returns `Unimplemented`.
- [ ] **Step 4: Run the gates** plus `buf lint`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(pipeline): WriteChunk wire protocol and windowed sender`

### Task 4: Storage pipeline stage (`WriteChunk` server)

**Files:**
- Create:
  - `storage/pipeline/registry.go`
  - `storage/pipeline/stage.go`
- Modify:
  - `storage/server/storage_handler.go` (add `WriteChunk`)
  - `storage/node.go`
  - `storage/config.go`
- Test:
  - `storage/pipeline/registry_test.go`
  - `storage/pipeline/stage_test.go`
  - `storage/config_test.go`

**Interfaces:**
- **Registry:**
  - `func NewRegistry() *Registry`
  - `func (r *Registry) Acquire(ctx context.Context, chunkID string, gen uint64) (context.Context, func(), error)`:
    - If a live claim on `chunkID` has a lower generation, that claim's context is cancelled. Acquire then waits until it releases, or until `ctx` ends.
    - An equal or higher live generation → `ErrStaleGeneration`.
    - The returned context is cancelled when a newer generation supersedes this claim. The `func()` releases the claim and is idempotent.
  - `func (r *Registry) Len() int`
- **Stage:**
  - `type StageConfig struct{ NodeID string; Window int; AckTimeout time.Duration }`
  - `type Dialer interface{ Get(addr string) (*grpc.ClientConn, error) }`. `replication.PeerDialer` satisfies it.
  - `func NewStage(cfg StageConfig, s store.Store, d Dialer, reg *Registry, logger *logging.CLogger) *Stage`
  - `func (st *Stage) Serve(stream grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck]) error`
- **Header checks.** Return gRPC `InvalidArgument` with no ack when any of these fail:
  - the first message is not a header
  - `chunk_id` is empty
  - `0 ≤ expected_size ≤ chunk.MaxChunkBytes` does not hold
  - `len(expected_sha256) != 32`
  - the `downstream` list contains the node's own ID or duplicate IDs, or the chain would be longer than `MaxChainLength`
- **Early rejections.** These send an error ack with seqno −1 and the node's own status, then end the stream:
  - `ErrStaleGeneration` → `STALE_GENERATION`
  - `store.FreeSpace() < expected_size` → `NO_SPACE`
- **Packet checks.** Seqno, offset, size or CRC wrong, or the total overrunning `expected_size`: own status `CHECKSUM_MISMATCH` for a CRC mismatch, `ERROR` for the rest.
- **Finalize.** Runs `chunk.ChunkWriter.Finalize(expected_sha256)` once the size is confirmed equal. Error mapping:
  - SHA mismatch → `CHECKSUM_MISMATCH`
  - `ErrChunkExists` → `CONFLICT`
  - `ErrInsufficientSpace` → `NO_SPACE`
  - anything else → `ERROR`
- **Concurrency:**
  - One upstream receive loop that also verifies packets. A local writer goroutine and a downstream forwarder plus ack reader. A responder that sends upstream acks in seqno order, merging own + downstream statuses.
  - At most `Window` packets are received but not yet acked upstream.
  - A downstream ack missing for `AckTimeout` makes the stage report `UNREACHABLE` for `downstream[0]`.
  - Upstream silence for `AckTimeout` mid-chunk aborts the stage.
- **Outcomes:**
  - On any failure, or on cancellation by `Acquire`'s context or the stream's context, the writer is aborted. Its temp file is removed unless Finalize succeeded.
  - The final ack is sent only after `store.Commit` returned.
  - Downstream failures arriving after a successful local commit leave the commit in place and report `OK` with the node's SHA.
- **Config:**
  - `PipelineWindow int`, default 16, env `STORAGE_PIPELINE_WINDOW`, JSON `pipeline_window`
  - `PipelineAckTimeout time.Duration`, default 30s, env `STORAGE_PIPELINE_ACK_TIMEOUT`, JSON `pipeline_ack_timeout`
- **Wiring:**
  - `NewStorageServerHandler` gains a required `stage *pipeline.Stage` parameter before its variadic `r ...Replicator`, stored in a `Stage` field.
  - `WriteChunk` delegates to `Stage.Serve`.
  - `StorageNode` builds one `Registry` and one `Stage` using its `PeerDialer`.

- [ ] **Step 1: Write failing tests.** In `stage_test.go`, the harness starts N real gRPC servers on `127.0.0.1:0`. Each has a `DiskStore` in `t.TempDir()` and a test server type that embeds `UnimplementedStorageServiceServer` and delegates `WriteChunk` to its Stage. Data is sent with `internal/pipeline.Send`, which Task 3 produces.
  - `TestStage_ThreeNodeChain`: payload sizes `0, 1, 65536, 65537, 150*1024`.
    - `Confirmed` has 3 nodes.
    - Each store's `Verify(id)` equals `sha256(payload)` and `Meta(id).Size` equals `len`.
  - `TestStage_FinalAckAfterCommit`: wrap the last node's store so that `Commit` records a timestamp, and the test client records when it saw the final ack. Assert the commit happened first.
  - `TestStage_CRCMismatchBlamesReceiver`:
    - The raw stream sends one packet with a wrong `crc32c` to a 2-node chain.
    - The ack is `[n1 CHECKSUM_MISMATCH]`.
    - No temp files remain on either node.
  - `TestStage_SHAMismatch`: a wrong `expected_sha256` → the final ack has `CHECKSUM_MISMATCH` for every node, and no chunk is stored anywhere.
  - `TestStage_DownstreamDiesMidStream`: stop node 3's server after the first acked packet → `Blamed() == [n3]` (`UNREACHABLE`), `n1` and `n2` are `ABORTED`, and no temp files remain.
  - `TestStage_WindowBoundsAndAckTimeout` (Review Focus 2): node 2 is a fake that reads but never acks, with `Window=4` and `AckTimeout=500ms`.
    - The fake receives exactly 4 packets.
    - The client sees `[n1 ABORTED, n2 UNREACHABLE]` within 2s.
  - `TestStage_UpstreamCancelCleansUp` (Review Focus 1): cancel the client ctx mid-chunk. Within 2s, on every node the store temp directory is empty and `Registry.Len() == 0`.
  - `TestStage_RejectsSelfOrDuplicateInChain` (Review Focus 3): `downstream` contains node 1's own ID, or `[n2,n2]` → `InvalidArgument`.
  - `TestStage_StaleGenerationRejected`: hold generation 5 open on node 1, then open generation 3 → the ack is `[n1 STALE_GENERATION]`, with seqno −1.
  - `TestStage_NewerGenerationSupersedes`: generation 1 open mid-chunk, then generation 2 for the same chunk completes. Generation 1's stream ends with an error, and the chunk is stored once.
  - `TestStage_ConflictDifferentContent`: the chunk is already stored with other bytes → `CONFLICT`.
  - `TestStage_NoSpace`: store with a capacity limit below `expected_size` → `NO_SPACE`, seqno −1.
  - Registry unit tests:
    - `TestRegistry_SupersedeWaitsForRelease`
    - `TestRegistry_EqualGenerationStale`
    - `TestRegistry_ReleaseIdempotent`
  - Config tests for the two new fields: env, JSON, and rejecting ≤ 0.
- [ ] **Step 2: Run** `go test -race ./storage/pipeline/ ./storage/ -v`. Expected: FAIL.
- [ ] **Step 3: Implement** as specified, then wire it in `storage/node.go`.
- [ ] **Step 4: Run the gates.** Expected: PASS.
- [ ] **Step 5: Commit** `feat(storage): WriteChunk pipeline stage with windowed forwarding, ordered acks and generation claims`

### Task 5: Repair as a one-node pipeline

**Files:**
- Modify:
  - `storage/replication/manager.go`: rename it to `storage/replication/repair.go`.
- Create: `storage/replication/source.go`
- Test: `storage/replication/repair_test.go`, which replaces the fan-out tests in `manager_test.go`.

**Interfaces:**
- **`source.go`:** `func newChunkSource(r *chunk.ChunkReader) pipeline.Source`.
  - Frames are read with `frameSize = pipeline.PacketSize`.
  - An empty chunk yields one empty `last` packet.
  - A reader error, including `chunk.ErrCorruptBlock`, is returned as-is.
- **Copy step:** `replicateToSingleNode(ctx, chunkId, address)` becomes `copyChunk(ctx context.Context, job RepairJob) error`. It:
  1. opens a `ChunkReader`
  2. reads `store.Meta(id)` for `Size` and `SHA256`
  3. calls `pipeline.Send` with the chain `[{ID: job.TargetNodeID, Addr: job.Target}]`, `Generation: uint64(time.Now().UnixNano())` on every attempt, `FileID: ""` and default options

  It succeeds only when `len(res.Confirmed(meta.SHA256)) == 1`; otherwise it returns `res.Err()`.
  - A `chunk.ErrCorruptBlock` from the source goes through the existing `readError`, which quarantines and reports it.
  - A corrupt source is not retried: it is wrapped so that `policy.Do` stops. Use the existing retry package's non-retryable mechanism if there is one; otherwise check `errors.As` in the closure and return early.
- **Unchanged:** `EnqueueRepair`, the worker pool, in-flight dedup, and the `ReportRepairResultRequest`, which carries `TargetNodeId` and `DispatchToken` exactly as before.
- **Kept until Task 7:** the fan-out (`ReplicateToNodes*`, `ReplicatorToNodes`, and `replicateToSingleNode` over `ReplicateChunk`). The legacy `PutChunk` path still uses it, and the integration tests that rely on it are only migrated in Task 7. After this task, nothing on the repair path calls it.

- [ ] **Step 1: Write failing tests** in `repair_test.go`. Use real source and target stores, and a target gRPC server running the Task 4 Stage.
  - `TestRepair_CopiesAndReportsWithToken`: the target store verifies the SHA. The mock metaclient got `ReportRepairResult{JobSucceed: true, TargetNodeId, DispatchToken}` echoing the job.
  - `TestRepair_CorruptSourceQuarantinedNotSent`:
    - Flip a byte in the source chunk file.
    - The target never stores the chunk.
    - The source chunk is quarantined.
    - `ReportCorruption` and a failed `ReportRepairResult` were both called.
  - `TestRepair_EmptyChunk`.
  - `TestRepair_TargetConflictFails`: the target already holds other bytes → a failed report.
- [ ] **Step 2: Run** `go test -race ./storage/replication/ -v`. Expected: FAIL.
- [ ] **Step 3: Implement.** Move the repair-only tests out of `manager_test.go`; its fan-out tests stay until Task 7.
- [ ] **Step 4: Run the gates.** Expected: PASS. The integration repair tests now repair over WriteChunk.
- [ ] **Step 5: Commit** `refactor(storage): repair over WriteChunk with verified source and target`

### Task 6: Client pipelined upload with recovery, W rule and zero-byte files

**Files:**
- Modify:
  - `client/internal/storageclient/{client,grpc,mock}.go`
  - `client/internal/metadataclient/{client,grpc,mock}.go`
  - `client/internal/service/upload.go`
  - `client/internal/dfsclientconfig/config.go`
  - `client/dfsclient/{options,client}.go`
- Create: `client/internal/service/chunk_writer.go`
- Test:
  - `client/internal/service/chunk_writer_test.go`
  - `client/internal/service/service_test.go`

**Interfaces:**
- **`storageclient.Client`:** replaces `PutChunk` with `WriteChunk(ctx context.Context, chain []pipeline.Node, h pipeline.Header, data []byte) (pipeline.Result, error)`. The gRPC implementation calls `pipeline.Send(…, pipeline.BytesSource(data), Options{Window, AckTimeout from config})`.
- **`MockClient`:**
  - Records `WriteCalls{Chain, Header}`.
  - Simulates the pipeline. `FailNode map[string]FailSpec{Code pb.WriteStatus; Times int}` makes that node return the code in an error ack while `Times > 0`. On success it stores the data under each node and returns all-`OK` final statuses with `sha256(data)`.
- **`metadataclient`:**
  - `type Node = pipeline.Node`, a type alias so the client never converts between node types.
  - `Placement{ChunkID string; Pipeline []Node}`, which replaces `Primary` and `Replicas`.
  - `CreateFile` returns `(CreateFileResult{FileID string; Placements []Placement; MinWriteReplicas, ReplicationFactor int}, error)`.
  - `CommitChunk(ctx, chunkID, fileID string, nodeIDs []string, sha []byte, size int64) error`
  - `ReplacePipelineNode(ctx, chunkID, fileID string, exclude []string, count int) (nodes []Node, minWrite, rf int, err error)`
  - The mock implements both and can inject errors per call.
- **`chunk_writer.go`:** `func (s *UploadService) writeChunk(ctx context.Context, fileID string, d chunker.ChunkDescriptor, data []byte, p chunkPlan) error`, where `type chunkPlan struct{ Chain []metadataclient.Node; MinWrite, RF int }`. The algorithm:

  ```
  chain := dedupByID(p.Chain); exclude := {}; gen := 0; sha := sha256(data)
  for attempt in 1..cfg.RetryAttempts:
    if len(chain) < RF: add ReplacePipelineNode(chunk, file, ids(exclude ∪ chain), RF-len(chain));
                        ResourceExhausted → add nothing; NotFound → return ErrUploadExpired
    if len(chain) < MinWrite: return ErrInsufficientReplicas (wrapping the last failure)
    gen++; res, err := storage.WriteChunk(ctx, chain, Header{chunk, file, gen, size, sha}, data)
    if err != nil: return err                       // ctx or local
    if ok := res.Confirmed(sha); len(ok) >= MinWrite:
        switch err := CommitChunk(ctx, chunk, file, ids(ok), sha, size); code(err) {
        case OK: return nil
        case NotFound: return ErrUploadExpired
        case ResourceExhausted: // a confirmed node died; rerun
        default: return err }
    exclude ∪= res.Blamed(); chain -= res.Blamed()
    sleep RetryPolicy backoff(attempt)
  return last failure
  ```

  Exported sentinels in `service`: `ErrInsufficientReplicas` and `ErrUploadExpired`.
- **`Upload`:**
  - Empty files are allowed. One descriptor with `Size 0` is uploaded as an empty chunk.
  - `uploadChunkWithRetry` is replaced by reading the chunk and calling `writeChunk`.
  - The manifest is marked done only after `CommitChunk` succeeds.
- **Config:**
  - `PipelineWindow int` (default 16) and `PipelineAckTimeout time.Duration` (default 30s), env `PIPELINE_WINDOW` and `PIPELINE_ACK_TIMEOUT`, validated > 0.
  - `FrameSize`, `WithFrameSize` and `FRAME_SIZE` are removed and their callers updated.
  - Add `WithPipelineWindow(n int)`.

- [ ] **Step 1: Write failing tests** in `chunk_writer_test.go` (mock metadata and storage):
  - `TestUploadChunk_HappyPath`: one `WriteChunk` call with gen 1 and the full chain, then `CommitChunk` with 3 IDs.
  - `TestUploadChunk_MidStreamFailureReplaces`:
    - `n2` fails once with `UNREACHABLE`, and `ReplacePipelineNode` returns `n4`.
    - `ReplacePipelineNode` was called with an exclude list containing `n2` (plus `n1` and `n3`) and count 1.
    - The second `WriteChunk` has gen 2 and chain `[n1,n3,n4]`.
    - `CommitChunk` has `[n1,n3,n4]`.
  - `TestUploadChunk_NoReplacementCommitsW`: `ReplacePipelineNode` gives `ResourceExhausted` → the second run uses `[n1,n3]`, and `CommitChunk` has 2 IDs.
  - `TestUploadChunk_BelowWFails`: `n2` and `n3` fail permanently and there are no replacements → `ErrorIs ErrInsufficientReplicas`, and `CommitChunk` is never called.
  - `TestUploadChunk_PartialFinalCommitsConfirmed`: the final ack is `n3 CHECKSUM_MISMATCH` → commit `[n1,n2]` without a rerun.
  - `TestUploadChunk_CommitRetryIdempotent` (Review Focus 4): the mock applies the commit, then returns `ResourceExhausted` once → a second run, then `CommitChunk` succeeds and the upload succeeds.
  - `TestUploadChunk_ExpiredUpload`: `CommitChunk` returns `NotFound` → `ErrorIs ErrUploadExpired`.
  - `TestUploadChunk_DedupsChain` (Review Focus 3): placement `[n1,n1,n2]` → the chain sent is `[n1,n2]`, topped up to RF.
  - In `service_test.go`:
    - Replace `TestUpload_EmptyFile` with `TestUpload_EmptyFileUploadsOneEmptyChunk`.
    - Adapt the existing upload tests to `WriteCalls`.
- [ ] **Step 2: Run** `go test -race ./client/... -v`. Expected: FAIL.
- [ ] **Step 3: Implement.** `PutChunk` disappears from the client only; the server `PutChunk` still exists until Task 7.
- [ ] **Step 4: Run the gates.** Expected: PASS. The integration uploads now go through `WriteChunk`, and the client commits.
- [ ] **Step 5: Commit** `feat(client): pipelined chunk upload with node replacement, W-quorum commit and empty files`

### Task 7: Remove the fan-out write path

**Files:**
- Modify:
  - `proto/storage/v1/storage.proto`, then `buf generate`
  - `storage/server/storage_handler.go`
  - `storage/node.go`
  - `storage/metaclient/client.go`
  - `integration/testutil/helpers.go`
  - every test listed in Step 1
- Delete:
  - `storage/server/replication_handler.go`
  - `storage/server/replication_handler_test.go`

**Interfaces:**
- **Proto:** delete `PutChunk`, `PutChunkRequest`, `PutChunkResponse`, `ReplicationService`, `ReplicateChunkRequest` and `ReplicateChunkResponse`.
- **Fan-out code:** delete `ReplicateToNodes`, `ReplicatorToNodes`, `ReplicateToNodesWithResult`, `replicateToSingleNode`, `fanoutTimeout` and the quorum code from `storage/replication`, along with their tests. Also delete the storage handler's `Replicator` interface and field, and its variadic constructor parameter.
- **Storage handler:** its `MetadataClient` interface keeps only `ReportCorruption`. The storage node never calls `CommitChunk`; remove it from `StorageMetadataClientInterface` and its mocks if nothing else uses it.
- **`testutil`:**
  - `PutChunkData` becomes `WriteChunkData(t *testing.T, ctx context.Context, chain []pipeline.Node, fileID, chunkID string, data []byte) []byte`. It dials `chain[0]`, calls `pipeline.Send` and fails the test unless every chain node is confirmed. It returns the SHA.
  - Add `CommitChunkData(t, ctx, meta pb_meta.MetadataServiceClient, fileID, chunkID string, nodeIDs []string, sha []byte, size int64)`. Old callers relied on the storage node committing, so they now call it after `WriteChunkData`.
  - `DialStorageFull` drops the replication client.

- [ ] **Step 1: Migrate every caller.** Run `grep -rn "PutChunk\|ReplicateChunk\|ReplicationService\|DialStorageFull" --include='*.go' . | grep -v '^./gen'`. It must end empty except for the names introduced here. The callers are:
  - `integration/meta_storage/{checksum,chunksize,file_ops,lifecycle,repair_after_node_death,replication,upload_download}_test.go`
  - `storage/node_lifecycle_test.go`
  - `storage/server/storage_handler_test.go`

  Rename `TestPutChunkRetryAfterCommit_Succeeds` to `TestWriteChunkRetryAfterCommit_Succeeds` (same assertions: two writes and two commits of the same chunk both succeed). Never weaken an assertion; a check that only made sense for fan-out (for example, the primary committing) moves to the client-commit equivalent.
- [ ] **Step 2: Delete** the RPCs, messages and handler, then run `buf generate`.
- [ ] **Step 3: Run the gates** plus `buf lint`. Expected: PASS, and `go build ./...` has no references to the removed symbols.
- [ ] **Step 4: Commit** `refactor!: remove PutChunk and ReplicateChunk fan-out in favour of WriteChunk`

### Task 8: Resumable uploads

**Files:**
- Modify:
  - `client/internal/manifest/manifest.go`
  - `client/internal/service/upload.go`
  - `client/dfsclient/{client,types}.go`
  - `client/cmd/dfs-cli/main.go`
- Test:
  - `client/internal/manifest/manifest_test.go`
  - `client/internal/service/resume_test.go` (new)

**Interfaces:**
- **`UploadManifest`:**
  - `Version int` (=2)
  - `FileID string`
  - `Created bool` (set once CreateFile succeeded or answered AlreadyExists for this ID)
  - `Filename string`
  - `SourcePath string` (absolute)
  - `SourceSize int64`
  - `SourceModTime time.Time`
  - `ChunkSize int64`
  - `ChunkIDs []string` (ordered)
  - `ChunkStatus map[string]bool` (done means committed in metadata)
  - `Pipelines map[string][]metadataclient.Node`
  - `MinWriteReplicas, ReplicationFactor int`
- **`Manager`:**
  - `Create`, `MarkChunkDone` and a new `Update(m *UploadManifest) error` write atomically (temp file plus rename).
  - `FindResumable(sourcePath, filename string) (*UploadManifest, error)` returns `ErrNoManifest` when nothing matches.
  - A manifest with `Version < 2` is ignored.
- **`Upload`:**
  - Writes the manifest **before** `CreateFile`, without `Created`, then sets `Created`, `Pipelines`, `MinWriteReplicas` and `ReplicationFactor`.
  - Deletes the manifest after `CommitFile` succeeds.
  - Keeps it on failure.
- **`Resume(ctx, filePath, fileName string, progress ProgressCallback) (*UploadResult, error)`:**
  1. Find the manifest. If `os.Stat` size or mtime differs from it → `ErrSourceChanged`.
  2. If `StatFile(fileName)` shows a complete file with this `FileID` → delete the manifest and return success.
  3. If `!Created`, run `CreateFile` with the saved ID and chunk IDs. `AlreadyExists` counts as created, with empty pipelines.
  4. Upload only the chunks not marked done. An empty pipeline starts empty and is topped up through `ReplacePipelineNode(count = 0 when RF is unknown)`.
  5. `CommitFile`, then delete the manifest.

  `ErrUploadExpired` from any chunk deletes the manifest and is returned.
- **Progress:** `ProgressCallback` becomes `func(chunkIndex, total int, bytes int64, err error)`. Chunks skipped on resume are reported as done up front. The SDK sums the `bytes` it is given, so `BytesDone` is monotonic. This fixes the Plan 1 follow-up.
- **SDK:** `func (c *Client) ResumeUpload(ctx context.Context, filePath, remoteName string, progress ProgressFunc) (*UploadResult, error)`.
- **CLI:** `dfs upload --file F [--name N] --resume` calls `ResumeUpload`. If there is no manifest it prints `no interrupted upload of F as N` and exits 1.

- [ ] **Step 1: Write failing tests:**
  - Manifest:
    - `TestManifest_AtomicWrite`: no `*.tmp` file is left behind.
    - `TestFindResumable_MatchesPathAndName`.
    - `TestFindResumable_IgnoresV1`.
  - Resume (mock clients):
    - `TestResume_SkipsDoneChunks`: 3 chunks with chunk 0 done → `WriteCalls` only for chunks 1 and 2, then `CommitFile` once and the manifest is deleted.
    - `TestResume_SourceChanged` (Review Focus 5): touch the source mtime → `ErrorIs ErrSourceChanged`, with no RPCs.
    - `TestResume_AlreadyCommitted`: `StatFile` returns complete with the same ID → success and no writes.
    - `TestResume_CreateFileLost`: `Created=false` and `CreateFile` → `AlreadyExists` → the chain comes from `ReplacePipelineNode(count 0)` and the upload completes.
    - `TestResume_Expired`: `CommitChunk` returns `NotFound` → `ErrUploadExpired` and the manifest is deleted.
    - `TestUpload_InterruptedLeavesManifest`: ctx cancelled after chunk 0 commits → the manifest exists with chunk 0 done.
- [ ] **Step 2: Run** `go test -race ./client/... -v`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the gates.** Expected: PASS.
- [ ] **Step 5: Commit** `feat(client): resumable uploads (dfs upload --resume)`

### Task 9: Safe downloads and path defaults

**Files:**
- Modify:
  - `client/internal/service/download.go`
  - `client/internal/dfsclientconfig/config.go`
  - `client/dfsclient/client.go`
  - `client/cmd/dfs-cli/main.go`
- Test: `client/internal/service/service_test.go`, `client/internal/dfsclientconfig/config_test.go` (new)

**Interfaces:**
- **`Download`:**
  - Writes to `os.CreateTemp(dir(final), "."+base(final)+".dfs-*")`, fsyncs it, then renames it over the final path.
  - On any failure the temp file is removed and an existing file at the final path is untouched.
  - A file of size 0 produces an empty file.
- **`func ResolveOutputPath(outputDir, remoteName, out string) string`** in `service`:
  - `out == ""` → `filepath.Join(outputDir, filepath.Base(remoteName))`
  - `out` is an existing directory → `filepath.Join(out, filepath.Base(remoteName))`
  - otherwise `out`
- **`DefaultConfig`:**
  - `OutputDir = "."`
  - `ManifestDir = filepath.Join(userCacheDir, "dfs", "manifests")`, where `userCacheDir` comes from `os.UserCacheDir()`. Fall back to `".dfs/manifests"` if that fails.
- **CLI:**
  - `upload --name` defaults to `filepath.Base(--file)`.
  - `download --out` defaults to `""`, and resolution is left to the SDK.

- [ ] **Step 1: Write failing tests:**
  - `TestDownload_FailureKeepsExistingFile`: write "old" to the output, make every replica fail → the file still reads "old" and no `.dfs-*` temp files remain.
  - `TestDownload_EmptyFile`: one empty chunk → a 0-byte output.
  - `TestResolveOutputPath`: a table covering the three rules, with `remoteName "a/b/c.txt"` → base `c.txt`.
  - `TestDefaultConfig_Paths`: OutputDir is `.` and ManifestDir is absolute or ends in `.dfs/manifests`.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the gates.** Expected: PASS.
- [ ] **Step 5: Commit** `fix(client): atomic downloads and sane output/manifest/name defaults`

### Task 10: End-to-end guarantees, failure injection and docs

**Files:**
- Create: `integration/meta_storage/pipeline_test.go`
- Modify:
  - `storage/node.go` (node options)
  - `integration/testutil/helpers.go`
  - `integration/e2e/e2e_test.go` (empty files now succeed)
  - `docs/storage.md`
  - `docs/client.md`
  - `docs/configuration.md`
  - `docs/metadata.md` (ReplacePipelineNode, W)

**Interfaces:**
- **`storage.NewStorageNode`:** gains a trailing `opts ...NodeOption`, with `func WithServerOptions(o ...grpc.ServerOption) NodeOption`.
- **`testutil`:**
  - `WithStorageServerOptions(o ...grpc.ServerOption) StorageOption`
  - `FailWriteChunkOnce(afterPackets int) grpc.StreamServerInterceptor`: on its first `WriteChunk` stream, it fails `RecvMsg` with `codes.Unavailable` after `afterPackets` data packets. Later streams pass through.
  - `WithStorageCapacity(bytes uint64) StorageOption`, to steer placement order.
  - `(*TestCluster).Store(i int) store.Store`
  - `(*TestCluster).NodeID(i int) string`
- **Test config:** clusters use `MinWriteReplicas` 2 and RF 3.

- [ ] **Step 1: Write the tests:**
  - **`TestUploadAck_ChunksVerifiedOnAtLeastW`** (the M3 guarantee):
    - 3 storage nodes. Upload a 5-chunk file through the SDK.
    - Once Upload returns, for every chunk: FSM replicas ≥ W, and for every replica node `Store(i).Verify(chunk)` equals the FSM checksum and `Meta(chunk).Size` equals the FSM size.
    - Download and compare SHA-256.
  - **`TestPipeline_MidStreamFailure_ReplacesNode`:**
    - 4 storage nodes with capacities 4, 3, 2 and 1 × 64 MiB, so the chain is `[0,1,2]`.
    - Node 1 runs `FailWriteChunkOnce(2)`.
    - Upload a 1-chunk file → success. The chunk's FSM replicas are `{0,2,3}`, and the downloaded bytes match.
  - **`TestPipeline_CommitWThenRepairToRF`:**
    - 3 storage nodes, with node 2 running `FailWriteChunkOnce(1)`.
    - The upload succeeds right after commit with 2 replicas.
    - Within 15s repair brings the chunk to 3 replicas, and node 2's copy verifies.
  - **`TestUpload_ZeroByteRoundTrip`:** upload an empty file, `List` shows size 0, and the download is a 0-byte file.
  - **`TestUpload_ResumeAfterInterrupt`:**
    - `MaxParallelUploads=1`, 3 chunks.
    - The progress callback cancels the ctx after chunk 0.
    - `ResumeUpload` succeeds and the download matches.
  - **`e2e_test.go`:** flip the empty-file case to expect success.
- [ ] **Step 2: Run** `go test -tags integration -race -count=1 -timeout 600s ./integration/...`. Expected: PASS. If a test fails, use superpowers:systematic-debugging; never weaken an assertion.
- [ ] **Step 3: Update the docs:**
  - **`storage.md`:** the WriteChunk protocol (header, packets, acks, statuses, blame, window, generation, timeouts, final ack after commit). Remove PutChunk and ReplicateChunk. Fix `checksums.bolt` → `checksum.db` (a Plan 1 follow-up).
  - **`client.md`:** the upload recovery loop, the W rule, `--resume`, atomic downloads and defaults.
  - **`configuration.md`:** every new env var.
  - **`metadata.md`:** `ReplacePipelineNode` and `MinWriteReplicas`.
- [ ] **Step 4: Run the full gate set.** Expected: clean.
- [ ] **Step 5: Commit** `test: end-to-end pipeline guarantees and failure recovery; docs for chain replication`

---

## Finish

1. Run the whole-branch review per superpowers:subagent-driven-development `references/final-review.md`, on Opus, and apply its single fix wave.
2. Write `docs/superpowers/plans/2026-12-03-plan2-followups.md` in the Plan 1 follow-ups format. Put Plan 3 (topology and latency placement) items first, then items for later plans, including every parked review finding from the ledger. Commit it as `docs: record plan 2 follow-ups for later plans`.
3. Report to the user. Do not push or merge.
