# DFS → production-grade: hardening, pipelined writes, observability, geo console

## Context

The DFS (Go, Raft metadata + storage nodes + CLI/SDK) works on the happy path but has serious correctness bugs, no monitoring, no TLS, and a weak deploy story. The user wants a major upgrade they can deploy and present to their professor:
- fix the bugs and inconsistencies
- switch peer fan-out to HDFS-style pipelined (chain) writes
- add Prometheus/Grafana monitoring
- add a management website with a **real world map** of nodes and of where each file's chunks live
- ship docker-compose **and** a Helm chart
- state explicit guarantees and back them with tests
- give the professor a credible story about what is novel

The user chose two novelty features to build: **latency-aware chain ordering** and **verified guarantees with a chaos harness**. Erasure coding, scrubbing and priority repair are out of scope.

Work happens in a new worktree off `report-gen`, the latest branch, which already contains every other branch:
`git worktree add ../DFS-prod -b prod-hardening report-gen`

The first commit writes this design to `docs/superpowers/specs/2026-11-29-production-hardening-design.md`. It also untracks build and tool artifacts by adding them to `.gitignore`; the local files stay. Those artifacts are:
- `bin/storage`, `bin/metadata`, `bin/client/dfs-cli`
- `graphify-out/`, `.commandcode/`, `.venv-ppt/`
- the `report/*.aux|log|toc|out|lof|lot` files

## Findings that drive the plan (verified by exploration)

**Metadata**

Critical:
- `LastSeen` is not replicated (`metadata/fsm/types.go:79`). A new leader marks **every** node dead, and `TriggerRepair` evicts them from all replica lists (`metadata/scheduler/repair_scheduler.go:103`).
- Dead nodes are never revived: `CmdMarkNodeAlive` is never proposed, and re-register doesn't refresh `LastSeen` (`fsm.go:385`).
- Redirect lookup uses the bind address instead of the advertise address (`metadata/app.go:269`), and `GrpcAddr=[::]:4001`. Redirects fail in Docker.
- Restarting with `Bootstrap=true` fails with `ErrCantBootstrap` (`metadata/raft.go:92`).
- Snapshots share slices with live state, and `EvictChunkFromNode` mutates them in place (`fsm.go:699`).
- Draining a node evicts it before copying, so data can be lost.

Other:
- FSM getters return live pointers that callers read without locks.
- Repair `Attempts` never increments, so backoff is always 2s. Jobs are never marked lost. Queue overflow strands jobs. `time.AfterFunc` ignores Stop. Recovery runs only at Start, not on gaining leadership.
- `CommitChunk` is not idempotent, so client retries fail permanently (`fsm.go:618`). It also never sets `Size`.
- No GC: deleted or abandoned files keep their chunks forever, and repair keeps re-replicating them.
- `ListFiles` ignores its prefix. Duplicate names are allowed.

**Storage**
- Fan-out is store-and-forward after the full local commit. It waits for an ack every 32KB, and the quorum result is only logged (`storage/server/storage_handler.go:121-136`, `storage/replication/manager.go:153-216`).
- The temp path depends only on chunk ID, so concurrent writes collide (`storage/store/disk.go:519`).
- There is an fsync per 32KB frame (`storage/chunk/writer.go:85`).
- `usedSpace` resets to 0 on restart. Capacity is hardcoded at 4GiB with no statfs. Temp files are never cleaned up.
- The read path never verifies the stored checksum. The client ignores frame checksums. Replicas never check an expected checksum.
- There are several stream, fd and goroutine leaks (`replication_handler.go:58-93`, `manager.go:235-326`, `service/heartbeat.go:144`). There are no server keepalive or stream deadlines.
- Heartbeats carry no block reports.

**Client and deploy**
- Resume is unimplemented. `OutputDir` is unused. Download truncates the output before it succeeds. Name lookup does an O(N) `ListFiles`.
- Dockerfiles ship the full toolchain, and running under `sh | tee` swallows SIGTERM.
- No healthchecks, metrics, TLS, k8s or auth anywhere.
- Storage nodes only know `metadata-1` as a seed.
- One replication test is skipped unconditionally.

---

## Milestone 0: Baseline

Before touching the code:
- tag `v0-fanout`
- run a quick throughput benchmark (see M7) to record baseline numbers for the report

## Milestone 1: Correctness fixes (metadata)

**Liveness and failure detection**
- `metadata/watcher/node_watcher.go`: liveness stays leader-local. On gaining leadership (the `app.go` leadership loop), set every node's `LastSeen=now` and wait out a grace period of at least `DeadTimeout` before any death decision.
- Implement the real state machine: alive → suspect at `SuspectTimeout` (no repair) → dead at `DeadTimeout`, which triggers repair.
- A heartbeat or re-register from a suspect or dead node proposes `MarkNodeAlive`, refreshes `LastSeen` and triggers a reconcile.

**Leader redirection and bootstrap**
- Add `METADATA_GRPC_ADVERTISE`.
- Key `mdNodeRegistry` by the Raft *advertise* address.
- Bootstrap only if `!raft.HasExistingState`.

**FSM safety**
- Proper deep copy in `Snapshot`, and copy-on-write slices in every handler.
- Getters return copies. Fix the missing `nrMutex` in `handleCmdRegisterNode`.
- Commands get explicit numeric values (no iota reordering risk). The snapshot gets a `version` field.

**Idempotency and validation**
- `CommitChunk`: same checksum → success, and the replica sets are unioned. It records `Size`.
- `CreateFile`: validates chunk count against size, rejects duplicate chunk IDs, and enforces **unique file names** (a name index in the FSM).
- New `StatFile(name)` RPC. `ListFiles` gets prefix support and pagination.
- `CommitFile` rejects files that are not in the creating state.

**Repair scheduler**
- Attempts persist through the FSM, with exponential backoff.
- After `MaxRepairAttempts` the chunk becomes `lost`, with a metric and an alert.
- Dedupe through the FSM (use the existing `HasActiveRepairForChunkTarget`).
- On leadership gain, rebuild the pending queue from FSM state. Jobs time out.
- A ctx-aware retry timer. Fix the `pendingJobsSet` race.
- Draining nodes stay valid repair *sources* until their chunks are re-replicated, then move to decommissioned.

**Garbage collection**
- `DeleteFile` marks chunks `deleting`. Delete instructions ride on heartbeat responses, the same way repair jobs already do.
- The FSM purges a file once its replicas have acked.
- Uploads stuck in the creating state past `UploadLeaseTTL` (with the timestamp in the payload) are aborted the same way.

**Reads**
- Metadata reads go through `raft.VerifyLeader()` (linearizable).
- Liveness filtering is unified in one helper used by `GetFile`, `GetChunkLocations` and placement.

## Milestone 2: Storage hardening

- **Writes:**
  - Unique temp names (`<chunk>.<uuid>.tmp`).
  - At startup, clear `tmp/` and rebuild `usedSpace` from the index plus disk.
  - Capacity comes from `statfs`, with an optional `STORAGE_CAPACITY_BYTES` cap.
  - fsync once at finalize, plus fsync of the parent directory.
  - Use the writer's running hash instead of re-reading the file. Don't hold the store-wide lock during I/O.
- **Integrity:**
  - A per-64KB-block CRC32C sidecar alongside the whole-chunk SHA-256.
  - `GetChunk` verifies blocks while streaming. On a mismatch it aborts the stream, quarantines the replica and calls `ReportCorruption`.
  - The client verifies the per-frame CRC and the chunk SHA-256, and fails over to the next replica.
- **Block reports:** heartbeats carry incremental added/deleted chunk IDs. A full block report goes out every `BlockReportInterval`. The reconciler uses these instead of the one-shot report at register time.
- **Lifecycle:**
  - Server keepalive enforcement and idle-stream deadlines.
  - A maximum chunk size.
  - Graceful shutdown: stop accepting, drain with a timeout, then deregister.
  - Fix the stream, fd and goroutine leaks listed above.
  - Bounded job intake with no per-job goroutine spawn.
  - Multiple metadata seed addresses.

## Milestone 3: Pipelined (chain) replication, replacing fan-out

**New RPC.** `StorageService.WriteChunk(stream WritePacket) returns (stream WriteAck)` in `proto/storage/v1/storage.proto`. Clients and upstream nodes call the same RPC, so every node is just a pipeline stage.
- **Header packet:** `chunk_id`, `file_id`, `generation`, `downstream []NodeInfo` (the rest of the chain), `expected_size`, `expected_sha256`.
- **Data packet:** `seqno`, `offset`, `data` (64KB), `crc32c`, `last`.
- **Ack:** `seqno`, `statuses []{node_id, code}` covering this node plus everything downstream. The final ack also carries each node's computed SHA-256.

**Stage logic** (rewrite of `storage/server/replication_handler.go` and `storage_handler.go` write path):
- Receive a packet and verify its CRC.
- Forward it downstream and write it locally **concurrently**, with a bounded in-flight window (default 16 packets).
- Ack seqno *n* upstream only once the local write of *n* is done **and** the downstream ack for *n* has arrived. Statuses merge on the way up.
- At `last`: finalize (fsync, verify the expected SHA-256, rename), then send the final ack.

**Client** (`client/internal/storageclient/grpc.go`, `client/internal/service/upload.go`):
- An HDFS-style data queue plus ack queue with a sliding window.
- On a failure ack or a broken stream, identify the bad node and call the new metadata RPC `ReplacePipelineNode(chunk, exclude)`. Rebuild the chain, bump `generation`, and resend the chunk from offset 0. A simple resend is fine because chunks are ≤64MB. Stale-generation temp files are discarded.
- The client calls the idempotent `CommitChunk` with the nodes that finalized.
- Rule: commit only if confirmed ≥ `W` (`min_write_replicas`, default 2 of RF=3). Otherwise retry, then fail.
- Metadata repairs the chunk up to RF asynchronously.

**Repair** reuses `WriteChunk`: the source node becomes the "client" of a one-node pipeline. Source and target both verify checksums, so corruption is never propagated.

**Delete:**
- The fan-out and quorum code in `storage/replication/manager.go`.
- `ReplicateChunk`.
- `PutChunk`. It stays for one release behind a deprecation flag only if tests need it; otherwise it is removed.

**Also:**
- Resumable uploads: the manifest stores the server file ID and done chunks, and `dfs upload --resume` continues an interrupted upload.
- Download writes to a temp file and renames it at the end.
- `OutputDir` and basename defaults are fixed.

## Milestone 4: Topology and latency-aware placement (novelty #1)

- **Node location.** Every storage and metadata node gets `DFS_ZONE`, `DFS_REGION` and `DFS_GEO="lat,lon"`, sent at register time and stored in `NodeEntry`.
- **RTT probing.** Each storage node probes a bounded sample of peers every 10s using the gRPC health ping and keeps an EWMA. RTTs go into heartbeats and are stored leader-locally as an RTT matrix (not Raft-replicated, since they are soft state).
- **Placement** (`metadata/placement/strategy.go`, new `TopologyAware` strategy), in two steps:
  1. **Choose the set.** Pick RF nodes, maximizing distinct zones, then regions. Within that, weight by free space and penalize nodes with in-flight allocations. This also fixes "every chunk goes to the same top-3 nodes" by tracking reservations.
  2. **Order the chain.** Find the minimum-cost Hamiltonian path. The start cost is client → first hop: the client sends `client_location` (zone/geo) in `CreateFile`, and the proxy is zone match, else great-circle distance. Hop costs come from measured RTT, falling back to geo distance. RF ≤ 5 makes brute force trivial (≤120 permutations).
- **Reads** pick the nearest healthy replica the same way.
- **Guarantee:** if zones ≥ RF, losing any single zone loses no committed chunk.

## Milestone 5: Observability and security

**Admin HTTP port** in each binary (`internal/admin`): `/metrics` (Prometheus), `/healthz`, `/readyz`, and `/debug/pprof`, which is opt-in. All binaries also serve the standard gRPC health service.

**Metrics** use `prometheus/client_golang` plus `grpc-ecosystem/go-grpc-middleware/providers/prometheus`:
- **Raft:** state, term, commit/applied index, apply latency.
- **Nodes:** count by status.
- **Chunks** by health: healthy, under-replicated, lost.
- **Repair:** queue depth and job outcomes.
- **GC:** backlog.
- **Storage:** used/free bytes.
- **Pipeline:** per-stage packet latency.
- **Throughput:** read/write.
- **Integrity:** checksum failures.
- **RTT:** matrix gauges.

**Logging.** JSON slog with a request ID that propagates through gRPC metadata into storage and pipeline hops.

**`deploy/observability/`:**
- Prometheus config.
- Alert rules: no leader, node dead, under-replicated for more than 5m, chunk lost, disk above 85%.
- Provisioned Grafana dashboards: cluster overview, data plane, Raft.

**mTLS:**
- All gRPC connections (client↔metadata, client↔storage, storage↔storage, metadata↔storage) use `internal/tlsutil`.
- The Raft transport uses a TLS `StreamLayer`.
- `scripts/gen-certs.sh` creates a dev CA. Helm uses cert-manager.
- An insecure mode remains for tests and local dev, behind an explicit flag.

## Milestone 6: Management console with a geo map

**Backend.** A new binary, `console/` (`dfs-console`).
- Talks to metadata through a new `AdminService` gRPC API:
  - `ClusterStatus`: Raft peers, leader, term, indexes; nodes with zone/geo/capacity/status/RTT; chunk health counts.
  - `ListRepairJobs`.
  - `FileLayout(file)`: each chunk mapped to its replica nodes and pipeline order.
- Serves a REST/JSON API plus an SSE stream (polls about every 2s and pushes diffs/events).
- Uses the `dfsclient` SDK for upload, download and delete from the UI.
- Optionally proxies Prometheus queries for throughput sparklines.
- Admin login: a single admin password hash from env, with a session cookie.

**Frontend.** React + Vite + TypeScript, embedded with `go:embed`.
- The map is **d3-geo with a bundled world TopoJSON**, so it works offline during a demo.
- Implementation uses the `frontend-design` skill.

**Pages:**
- **Map:**
  - Nodes are pins colored by status; metadata nodes use a distinct glyph and the leader is marked.
  - Selecting a file draws arcs along each chunk's chain, and a chunk picker steps through chunks.
  - Repairs animate as arcs from source to target.
  - Dead nodes pulse red.
- **Overview:** leader, term, capacity, health counts, throughput, recent events.
- **Files:** searchable and paged. Per-file detail shows a chunk × replica grid annotated with zones, plus upload, download and delete.
- **Nodes:** disk bar, chunk count, RTT heatmap, drain button (calls `DeregisterNode`).
- **Repairs/GC:** job table.

## Milestone 7: Guarantees, chaos and benchmarks (novelty #2)

**`docs/GUARANTEES.md`** states each guarantee together with the test that checks it:
1. Metadata ops are linearizable and tolerate ⌊(n−1)/2⌋ metadata failures.
2. An upload ack means every chunk is fsynced and checksum-verified on ≥W replicas, spread across distinct zones when available.
3. A corrupt byte is never returned undetected (block CRC32C plus chunk SHA-256).
4. File visibility is atomic: readers never see a partial file. Files are immutable after commit.
5. A leader change never causes false node death or eviction.
6. Under-replicated chunks get back to RF within `DeadTimeout + repair time`, given a source and capacity.
7. Deleted and abandoned data is eventually reclaimed.
8. Every mutating RPC is safe to retry.

**`integration/chaos/`** (in-process, built on `integration/testutil/helpers.go`):
- A fault injector:
  - kill or restart nodes
  - partitions via a gRPC interceptor and Raft transport wrapper
  - slow links (added latency)
  - flipping bytes on disk
- A concurrent workload generator records a history.
- **Porcupine** checks linearizability of the file-namespace model (create / commit / delete / stat / list).
- An end-of-run invariant checker: every acked file downloads with the correct SHA-256, replication converges to RF, and no orphan chunks remain after GC.
- `make chaos` runs seeded scenarios, so failures are reproducible.

**Also:** `scripts/chaos.sh` runs the same kinds of faults against docker-compose, using `docker kill/pause` and `tc netem`.

**`cmd/dfs-bench`** compares:
- the old fan-out (`v0-fanout` tag) against pipelining: throughput and p50/p99 chunk latency
- naive against latency-aware chain ordering, under netem-emulated geo latencies (a compose profile `geo` that assigns per-node delays)

Results go into `docs/EVALUATION.md` as tables and charts for the report.

## Milestone 8: Deployment

- **Dockerfiles:**
  - Multi-stage, with distroless/static nonroot runtime images.
  - Exec-form entrypoints, so signals are delivered.
  - Logs go to stdout.
  - A built-in `healthcheck` subcommand.
  - The `go mod download` layer is cached.
  - Images: one per binary, including `console`.
- **`deploy/compose/`** (replaces the generated compose):
  - 3 metadata nodes, N storage nodes across 3 fake zones/geos, console, Prometheus and Grafana.
  - Healthchecks, `depends_on: service_healthy`, named volumes, an optional TLS profile and an optional `geo` netem profile.
  - Updated `scripts/run-cluster.sh`.
- **`deploy/helm/dfs/`:**
  - StatefulSets for metadata (headless service, stable Raft IDs, PVCs) and storage (PVCs, topology labels → `DFS_ZONE` via the downward API, anti-affinity).
  - A console Deployment and Ingress.
  - ServiceMonitor, PrometheusRule, PodDisruptionBudgets, probes, resources, and cert-manager Certificates.
  - Validated with `helm lint`, `helm template` and kind.
- **CI** (`.github/workflows/checks.yml`): `go test -race`, integration, chaos (short seeds), frontend build and lint, `helm lint`, and image builds.

## Docs

- Rewrite the README, `docs/configuration.md` and `docs/client.md` to match the code.
- Add `ARCHITECTURE.md` (with the pipeline diagram), `GUARANTEES.md`, `EVALUATION.md` and `NOVELTY.md`.
- Fix the doc-vs-code mismatches listed in the findings.

## Execution notes

- Order: M0 → M1 → M2 → M3 → M4 → M5 → M6 → M7 → M8.
- Each milestone is its own commit series, with tests passing (`make test-all`, `make integration-test`, `-race`) before moving on.
- Proto changes go through `buf generate`. Wire compatibility with the old version is not preserved; this is a fresh deploy.
- Reuse what already exists: `internal/leaderclient`, `internal/retry`, `storage/replication/peer_dialer.go`, the `integration/testutil` cluster builders, and the heartbeat piggyback channel (now used for repair *and* delete instructions).

## Verification

1. Unit tests plus `go test -race ./...`, and `make integration-test`, all green, with new tests for:
   - leader failover not killing nodes
   - dead-node revival
   - idempotent commit
   - a pipeline node failing mid-stream (replacement and commit with ≥W)
   - a corrupt replica on read (failover plus a `ReportCorruption` call)
   - GC after delete
   - abandoned-upload expiry
   - zone-spread placement
   - chain ordering
2. `make chaos` over at least 20 seeds passes the Porcupine and invariant checks.
3. `deploy/compose up`:
   - upload and download through the CLI and the console
   - kill a storage container and watch the map and Grafana show it dead, then repair arcs, then back to healthy
   - kill the metadata leader and confirm the console follows the new leader with no mass node death
4. `helm install` on kind with TLS on: pods become ready, an upload/download round-trip works, and ServiceMonitor targets are up.
5. `dfs-bench` numbers recorded in `EVALUATION.md`: pipeline vs fan-out, and latency-aware vs naive ordering.

## What to tell the professor (novelty framing, also written to `docs/NOVELTY.md`)

Don't claim the building blocks as new; GFS, HDFS and Raft are prior art. Claim these specific, evaluated contributions:
1. **Latency- and failure-domain-aware chain ordering.** Write-pipeline order is treated as a minimum-cost Hamiltonian path over *measured* inter-node RTTs, while keeping zone spread as a hard constraint. HDFS orders by static rack distance only. Evidence: the bench under emulated geo latency (p50/p99 write latency, naive vs aware).
2. **Control-plane message economy.** Repair *and* GC instructions ride on heartbeats, so the metadata service never initiates connections to storage nodes. Quantify RPC counts compared with a push model.
3. **Guarantees that are stated and machine-checked.** The eight guarantees are each tied to a chaos scenario and a Porcupine linearizability check. Most student DFS projects (and many papers' prototypes) only test the happy path.
4. **A geo-observable control plane.** The live world map shows replica placement and repair flows, so the failure-domain guarantee is something you can see.

Present #1 and #3 as the research contributions, and #2 and #4 as engineering contributions.
