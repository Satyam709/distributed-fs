# Plan 4 — Guarantees, Chaos Harness and Benchmarks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** State the DFS's eight guarantees and machine-check them. An in-process chaos harness injects faults while a concurrent workload runs. Porcupine checks the history for linearizability, and an invariant checker validates the end state. `dfs-bench` measures pipelined writes against the old fan-out.

**Architecture:**
- **Fault hooks.** Small test-only hooks in production code: gRPC server and dial options for both binaries, and a wrappable raft stream layer. With these, `integration/chaos` can isolate nodes, slow links, kill and restart nodes, and flip bytes on disk.
- **Workload.** Seeded workers issue Put/Stat/Delete/List through the SDK and the metadata API and record a Porcupine history.
- **Checks.** After the faults heal, an invariant checker confirms three things:
  - every acknowledged file downloads with the right SHA-256
  - replication converges to RF
  - no orphan chunks remain after GC
- **Bench.** `dfs-bench` is a standalone SDK program. `scripts/bench.sh` builds it, together with that ref's binaries, at any git ref, so `v0-fanout` and `HEAD` are measured the same way.

**Tech Stack:** Go 1.25, `github.com/anishathalye/porcupine`, hashicorp/raft (`NetworkTransport` with a custom `StreamLayer`), gRPC interceptors, testify, bash.

**Spec:** `docs/superpowers/specs/2026-11-29-production-hardening-design.md`, Milestone 7 (and the Docs section for `GUARANTEES.md` and `EVALUATION.md`).

**Depends on:** Plan 3. It uses `AdminService` (`ClusterStatus`, `FileLayout`) for convergence checks, and `scripts/local-cluster.sh`'s conventions for the bench.

## Scope rulings (made while planning, 2026-12-04)
- **Partitions are node isolation.** An isolated node can neither serve nor send RPCs, and its raft stream layer refuses to dial or accept. Pairwise partitions are out of scope, because a gRPC server cannot identify which peer is calling.
- **No Docker chaos yet.** `scripts/chaos.sh`, which uses docker kill and `tc netem`, moves to the deploy plan (M8), because Docker is not on the dev VM and the compose file gets rewritten there.
- **Topology parts wait for Plan 5.** The bench's latency-aware vs naive ordering and Guarantee 2's zone-spread clause wait for Plan 5 (topology). `GUARANTEES.md` marks the clause "pending Plan 5".
- **Chunk latency is file latency.** The bench measures it with one-chunk files (file size = chunk size), because the SDK does not expose per-chunk timings.

## Global Constraints

**Carried from Plans 1–3**
- No proto change is expected. If one is needed, it is additive, uses `buf generate`, and keeps `buf lint` clean.
- FSM `Apply` is deterministic. The next free command number is 19, and none is expected.
- Production behaviour is unchanged when no fault hook is set. Every hook is an option whose default is the current code path.
- `StorageNode.Stop()` does not deregister.

**Chaos constants (exact)**
- Workers: 4.
- Name pool: 8 names per worker (`w<k>-n<i>`), under the prefix `chaos/<seed>/`.
- Payloads: random 0–300 KiB, from the seeded RNG.
- Run length: 25 s of workload under faults, then a 5 s quiet tail with no faults.
- Fault interval: one fault action every 2–4 s, chosen from the scenario's fault set, healed after 1–3 s.
- Convergence deadline after the tail: 90 s, with the cluster on `FastLiveness` and `FastStorage`.
- Cluster: 3 metadata nodes, 5 storage nodes, RF 3, W 2. Chunk size 128 KiB, so files span several chunks.
- RNG: `math/rand/v2` `rand.New(rand.NewPCG(seed, 0x5eed))`. Each worker derives its own stream as `NewPCG(seed, uint64(k+1))`.

**Build tags and targets**
- `integration/chaos` builds under the tag `chaos`. It is not part of the normal integration gate.
- The one exception is `TestChaosSmoke`, which builds under `integration` and runs seed 1 of the `mixed` scenario, so the regular gate exercises the harness.
- `make chaos` runs `go test -tags chaos -race -count=1 -timeout 3600s ./integration/chaos -run TestChaos -chaos.seeds=$(SEEDS)`.
  - `SEEDS` defaults to `1-20`.
  - `make chaos SEED=7 SCENARIO=isolate-leader` reproduces one run.

**Gates.** Every task ends with all of these green:
- `make fmt-check`
- `golangci-lint run --build-tags=integration,chaos ./...` (v2.15.0)
- `go test -race -count=1 -short ./...`
- `go test -tags integration -race -count=1 -timeout 600s ./integration/...`
- From Task 4 on, also `make chaos SEEDS=1-3`.

**Commits**
- One commit per task, plus separate fix commits from review rounds.
- Conventional style, ending with the session attribution lines.
- Never push or merge.

## Review Focus

1. **An operation whose outcome is unknown** (a timeout or Unavailable in the middle of a fault). It must be recorded as ambiguous, never as failed, or Porcupine reports false violations. Test: Task 3 `TestModel_AmbiguousPutEitherWay`.
2. **A Put whose upload failed after CreateFile.** The name stays reserved until the upload lease expires. The worker retires that name, so the model is never asked to explain `ErrNameTaken` on a name it believes is free. Test: Task 3 `TestWorker_RetiresNameAfterFailedPut`.
3. **The metadata leader is isolated while uploads are in flight.**
   - No acknowledged file is lost.
   - No live storage node is marked dead by the new leader. This is Guarantee 5.
   - Test: Task 4 scenario `isolate-leader`.
4. **A flipped byte on one replica.** A download still returns correct bytes, and the corrupt replica is repaired. Test: Task 4 scenario `flip-byte`, through `CheckDownloads` and `CheckReplication`.
5. **A failing seed must be reproducible from the test output alone.** The failure message prints `make chaos SEED=<n> SCENARIO=<name>` and the path of the saved history. Test: Task 4 `TestRunner_FailureMessageNamesSeed`.

---

### Task 1: Fault-injection hooks in the binaries

**Files:**
- Create:
  - `metadata/raftnet.go`: a TCP `raft.StreamLayer`
  - `metadata/raftnet_test.go`
- Modify:
  - `metadata/raft.go`: build the transport with `raft.NewNetworkTransportWithConfig` over the stream layer
  - `metadata/app.go`: options
  - `storage/node.go` and `storage/service/*`: dial options reach the metaclient and `PeerDialer`
  - `integration/testutil/helpers.go`: pass-through options, plus `RestartMetaNode`

**Interfaces:**
- Metadata:
  - `type StreamLayerWrapper func(raft.StreamLayer) raft.StreamLayer`
  - `func WithRaftStreamLayer(w StreamLayerWrapper) AppOption`
  - `func WithGRPCServerOptions(opts ...grpc.ServerOption) AppOption`
- `newTCPStreamLayer(bindAddr string, advertise net.Addr) (raft.StreamLayer, error)`:
  - `Dial(addr, timeout)` uses `net.DialTimeout`.
  - `Accept`, `Close` and `Addr` go through the listener.
  - Transport settings stay the same: `MaxPool 3`, `Timeout 10s`.
- Storage:
  - `func WithDialOptions(opts ...grpc.DialOption) NodeOption`. These are appended for both the metadata client and the `PeerDialer`.
  - Storage already has `WithServerOptions`.
- testutil:
  - `MetaOption`-style pass-throughs `WithMetaAppOptions(...metadata.AppOption)` and `WithStorageDialOptions(...grpc.DialOption)`.
  - `func (m *MultiMetaCluster) StopMetaNode(i int)`
  - `func (m *MultiMetaCluster) RestartMetaNode(t TB, i int)`. It keeps the raft dir and the raft addr; the gRPC addr may change, and `Addrs[i]` is updated.

- [ ] **Step 1: Write the failing tests:**
  - `TestTCPStreamLayer_DialAccept`
  - `TestWithRaftStreamLayer_WrapperIsUsed`: the wrapper counts dials; a 3-node cluster elects a leader and the count is > 0.
  - `TestStorageDialOptions_Applied`: a counting unary client interceptor sees `Heartbeat` calls.
  - `TestRestartMetaNode_RejoinsCluster`: stop a follower, restart it, and a write through the leader is later applied on it.
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement.
  - The existing raft and failover tests must pass unchanged. This proves the default path is equivalent.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `feat(test): fault-injection hooks for raft transport and gRPC`.

### Task 2: Fault injector

**Files:**
- Create:
  - `integration/chaos/faults.go`, `integration/chaos/faults_test.go`
  - `integration/chaos/cluster.go`: builds the chaos cluster with hooks installed
- Every file in the package carries `//go:build chaos || integration`.

**Interfaces:**
- `type Switch struct` holds atomic state: `Isolated() bool` and `Delay() time.Duration`.
  - `func (s *Switch) ServerOptions() []grpc.ServerOption`: unary and stream interceptors. They return `codes.Unavailable` while isolated, and sleep `Delay` before the handler otherwise.
  - `func (s *Switch) DialOptions() []grpc.DialOption`: the same rules, on the client side.
  - `func (s *Switch) WrapStreamLayer(raft.StreamLayer) raft.StreamLayer`. While isolated, `Dial` fails and accepted conns are closed at once. Already-open conns are closed when isolation starts: track them and `Close()` them.
- `type Cluster struct{ Full *testutil.FullCluster; Meta []*Switch; Storage []*Switch }` and `func StartCluster(t testutil.TB, seed uint64) *Cluster`, using the constants above.
- `type Injector struct` with `func NewInjector(c *Cluster, rng *rand.Rand, log func(string, ...any)) *Injector`. Actions:
  - `KillStorage(i)`, `RestartStorage(i)`
  - `KillMeta(i)`, `RestartMeta(i)`
  - `Isolate(kind string, i int)`, `Heal(kind string, i int)`, where kind is `"meta"` or `"storage"`
  - `SlowLink(kind string, i int, d time.Duration)`
  - `FlipByte(storageIdx int) (chunkID string, err error)`: pick a random stored chunk with `Store(i)`, find its file under the node's data dir, flip one byte at a random offset with `os.OpenFile` + `WriteAt`, and log the chunk ID.
  - `LeaderIndex() int`
- Every action is logged with a monotonic timestamp. `Heal` is idempotent.
- The injector never lets more than 1 metadata node or 2 storage nodes be down or isolated at once. That keeps RF 3 / W 2 and the raft majority feasible.

- [ ] **Step 1: Write the failing tests** (under the `integration` tag):
  - `TestSwitch_IsolateBlocksRPCs`
  - `TestSwitch_DelayAddsLatency`: ≥ the delay, measured on a `Heartbeat`-like unary call against a bufconn test server.
  - `TestIsolateLeader_NewLeaderElected`
  - `TestFlipByte_DownloadStillCorrect`: upload, flip a byte on one replica, then the SDK download matches the original SHA-256.
  - `TestInjector_BoundsConcurrentFaults`
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `test(chaos): fault injector for isolation, latency, kills and bit flips`.

### Task 3: Workload, history and Porcupine model

**Files:**
- Create:
  - `integration/chaos/model.go`, `integration/chaos/model_test.go`
  - `integration/chaos/workload.go`, `integration/chaos/workload_test.go`
- Modify: `go.mod` (add `github.com/anishathalye/porcupine`, pinned).

**Interfaces:**
- **Ops:**
  - `type OpKind int` with values `OpPut`, `OpStat`, `OpDelete` and `OpList`.
  - `type Input struct{ Kind OpKind; Name, FileID string; SHA [32]byte; Prefix string }`
  - `type Output struct{ Ambiguous bool; OK bool; NameTaken bool; NotFound bool; FileID string; SHA [32]byte; Names []string }`
- **Model state:** `map[name]entry{FileID string; SHA [32]byte}`, kept immutable (copy on step).
- **`Step` rules:**

  | Op | Outcome | Model step |
  |---|---|---|
  | Put | OK | name absent → add {FileID, SHA} |
  | Put | NameTaken | valid only if the name is present |
  | Put | Ambiguous | either add it or leave the state unchanged; both branches are legal |
  | Stat | found | the state has the name with the same FileID and SHA |
  | Stat | NotFound | the name is absent |
  | Delete(FileID) | always OK (idempotent) | remove any name mapped to that FileID; `Ambiguous` is the same, since Delete is idempotent |
  | List(prefix) | — | `Names` sorted equals the sorted model names under the prefix |

  - Stat sees only complete files: `StatFile` answers NotFound for `creating`.
- `func Model() porcupine.Model`, with `Equal` comparing states by value and `DescribeOperation` giving readable output.
- **Classification:** `func Classify(err error) (definiteFailure bool)`.
  - Definite: gRPC `InvalidArgument`, `AlreadyExists` / `dfsclient.ErrNameTaken`, `NotFound`.
  - Everything else (`Unavailable`, `DeadlineExceeded`, `Aborted`, `Internal`, context errors, any other upload failure) is ambiguous.
- **Worker:** `type Worker struct` with `func (w *Worker) Run(ctx context.Context, hist *History)`.
  - Each op is picked by weight: Put 40, Stat 30, Delete 15, List 15.
  - Put uses `dfsclient.UploadReader` with SHA-256 of the payload.
  - Stat uses metadata `StatFile`, plus the file's `checksum` as SHA. Confirm the FSM stores the whole-file SHA-256 that `UploadReader` sends; if it does not, Stat compares `FileID` only. Record which one in the ledger.
  - Delete: Stat the name first; delete is skipped if not found. Then `DeleteFile(id)`, recorded as a separate op.
  - List uses `ListFiles(prefix=chaos/<seed>/)`, following pagination until done.
  - Every op has a 10 s timeout.
  - **Name retirement:** after a Put that fails for any reason other than NameTaken, the worker retires that name for the rest of the run.
  - **Name ownership:** Puts only use the worker's own names. Stat, Delete and List range over all workers' names.
- **History:** `type History struct` with a mutex, `Record(clientID int, in Input, call, ret time.Time, out Output)`, and `Operations() []porcupine.Operation`.
  - Ambiguous ops get `Return` = the history end time plus 1 h, so Porcupine treats them as possibly concurrent with everything after them.
  - `func (h *History) Save(path string) error` writes JSON, and also `porcupine.VisualizePath` HTML next to it.

- [ ] **Step 1: Write the failing tests** (pure unit tests, no cluster):
  - `TestModel_SequentialPutStatDelete`
  - `TestModel_PutNameTakenRequiresPresence`
  - `TestModel_AmbiguousPutEitherWay`: two histories, one where a later Stat finds the file and one where it doesn't; both are linearizable.
  - `TestModel_StaleStatIsViolation`: Put OK, then a strictly later Stat that answers NotFound → `porcupine.CheckOperations` is false.
  - `TestModel_ListMatches`
  - `TestClassify`
  - `TestWorker_RetiresNameAfterFailedPut`, against a fake client interface (`type Client interface{ Put; Stat; Delete; List }` defined in `workload.go`).
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** All gates green.
- [ ] **Step 5:** Commit `test(chaos): workload, history and linearizability model`.

### Task 4: Scenarios, invariant checker and `make chaos`

**Files:**
- Create:
  - `integration/chaos/invariants.go`
  - `integration/chaos/runner.go`
  - `integration/chaos/chaos_test.go` (tag `chaos`)
  - `integration/chaos/smoke_test.go` (tag `integration`)
- Modify: `Makefile` (the `chaos` target); `.gitignore` (`integration/chaos/out/`).

**Interfaces:**
- Scenarios, as `map[string][]FaultKind` (exact names):

  | Scenario | Faults |
  |---|---|
  | `kill-storage` | KillStorage/RestartStorage |
  | `isolate-storage` | Isolate/Heal storage |
  | `isolate-leader` | Isolate/Heal the current metadata leader |
  | `kill-meta` | KillMeta/RestartMeta |
  | `slow-link` | SlowLink of 200–800 ms on a random node |
  | `flip-byte` | FlipByte, once per action |
  | `mixed` | all of the above |

- `func Run(t *testing.T, scenario string, seed uint64) Result`. It does the following, in order:
  1. start the cluster
  2. start the workers
  3. run the fault loop for 25 s
  4. heal everything
  5. run the 5 s quiet tail
  6. stop the workers
  7. run the Porcupine check (`CheckOperationsVerbose`, 60 s timeout; a timeout counts as a failure)
  8. run the invariants
- Invariants (functions in `invariants.go`). Each takes `ctx` and returns `error`.
  - **`CheckDownloads(final map[string]entry)`:** every file in the model's final state downloads through the SDK with SHA-256 equal to the recorded SHA. The final state is the state after the linearization porcupine found; use `CheckOperationsVerbose` info, or replay the definite ops in return order.
  - **`CheckReplication(deadline)`:** poll `ClusterStatus` until `chunk_health.under_replicated == 0 && lost == 0 && allocated == 0`, or fail at the deadline (90 s).
  - **`CheckNoOrphans(deadline)`:** for every storage node, the chunk IDs in `Store(i)` must be a subset of the FSM's chunks that list node i as a replica. Poll until it holds or the deadline passes. Repair and GC run on heartbeats.
  - **`CheckNoFalseDeaths(log)`:** during the run, no node that the injector never killed or isolated may be marked `dead`. Read this from the console-style diff of `ClusterStatus`, polled every 500 ms by the runner. This is Guarantee 5.
- On failure:
  - Save the history and the fault log to `integration/chaos/out/<scenario>-<seed>/`.
  - The `t.Fatalf` message includes `make chaos SEED=<n> SCENARIO=<name>` and that path.
- `-chaos.seeds` accepts `N`, `A-B` or a comma list. `-chaos.scenario` defaults to all scenarios.

- [ ] **Step 1: Write the failing tests:**
  - `TestChaos`: subtests `<scenario>/seed=<n>`.
  - `TestChaosSmoke`: mixed, seed 1, under `integration`.
  - `TestRunner_FailureMessageNamesSeed`: drive the failure path with a stub check and assert the message text.
  - `TestParseSeeds`
- [ ] **Step 2:** `make chaos SEEDS=1` fails before `runner.go` exists.
- [ ] **Step 3:** Implement.
  - Any real violation found here is a production bug. Fix it with its own regression test, in a separate commit inside this task, and record a ruling.
- [ ] **Step 4:** Check:
  - `make chaos SEEDS=1-20` passes for every scenario. Paste the summary into the task report.
  - All gates are green.
- [ ] **Step 5:** Commit `test(chaos): scenarios, invariants and make chaos`.

### Task 5: `GUARANTEES.md`

**Files:**
- Create: `docs/GUARANTEES.md`
- Modify: `README.md` (link it)

**Interfaces:**
- One section per guarantee, using the spec's exact wording for guarantees 1–8, each followed by:
  - **Scope:** the assumptions, such as "given a source replica and capacity" for G6.
  - **Checked by:** a bullet list of exact test names with their package paths, which are the deterministic tests from Plans 1–4 plus the chaos scenarios. Find them with grep, and only list tests that exist.
  - **Not covered:** honest gaps. G2's zone clause is "pending Plan 5 (topology)".
- A table at the top maps each guarantee to its chaos scenarios.

- [ ] **Step 1:** For each named test, run `go test -tags <tag> -run '^<Name>$' <pkg> -count=1` (or one combined `-run` regex per package) and confirm every test exists and passes. Record the command in the task report.
- [ ] **Step 2:** Write the doc.
- [ ] **Step 3:** All gates green.
- [ ] **Step 4:** Commit `docs: state the eight guarantees and the tests that check them`.

### Task 6: `dfs-bench` and `EVALUATION.md`

**Files:**
- Create:
  - `cmd/dfs-bench/main.go`, `cmd/dfs-bench/stats.go`, `cmd/dfs-bench/stats_test.go`
  - `scripts/bench.sh`
  - `docs/EVALUATION.md`
- Modify: `Makefile` (`bench` target); `.gitignore` (`.bench/`).

**Interfaces:**
- `cmd/dfs-bench` imports only the standard library and `client/dfsclient`. Keep it that way: `scripts/bench.sh` copies it into an old ref's worktree, and v0-fanout has the same `dfsclient.New`, `WithMetadataAddrs`, `WithChunkSize`, `UploadReader` and `Download` signatures. Check that against `git show v0-fanout:client/dfsclient/client.go` first.
- Flags:
  - `-meta` (comma-separated addrs, required)
  - `-files` (default 20)
  - `-size` (default 64 MiB)
  - `-chunk-size` (default = `-size`)
  - `-concurrency` (default 4)
  - `-label`
  - `-out` (JSON path; stdout if empty)
  - `-download` (default true)
- **`stats.go`:**
  - `func Summarize(durations []time.Duration, bytesEach int64) Summary`
  - `type Summary struct{ N int; P50, P99, Mean time.Duration; MBps float64 }`
  - Percentiles use nearest-rank on the sorted durations: index `ceil(p*N)-1`.
  - MBps = total bytes / wall-clock time of the whole phase / 2^20. Measure the wall clock separately; it is not the sum of durations.
- Output JSON: `{"label","ref","upload":Summary,"download":Summary,"files","size","concurrency"}`.
- **`scripts/bench.sh <ref> [--label L] [--netem DELAY]`:**
  1. Create `git worktree add .bench/<ref> <ref>` (detached), unless the ref is HEAD.
  2. Copy `cmd/dfs-bench` in.
  3. Build `metadata`, `storage` and `dfs-bench` there.
  4. Start 1 metadata and 3 storage nodes natively, on fixed ports 15001 (metadata) and 15101–15103 (storage), with data under `.bench/<ref>-data`. Read that ref's config env names from its own `metadata/config.go` and `storage/config.go`, because v0-fanout's names differ. Branch on what exists.
  5. Run the bench and write `.bench/<label>.json`.
  6. Stop the cluster.
  7. Remove the worktree.
- `--netem` runs `sudo tc qdisc add dev lo root netem delay <d>` and removes it on exit (`trap`). It fails clearly without passwordless sudo.
- **`make bench`** runs `bench.sh v0-fanout --label fanout` and `bench.sh HEAD --label pipeline`, then prints a markdown comparison table from the two JSON files with `jq`. If `jq` is missing, add a `-compare a.json b.json` mode to dfs-bench and use it instead.
- **`docs/EVALUATION.md`:**
  - the setup (machine, Go version, cluster shape, flags)
  - a table of upload and download p50, p99 and MB/s for fan-out vs pipeline
  - a `mermaid xychart-beta` bar chart of upload MB/s
  - a short interpretation
  - a "pending Plan 5" section for latency-aware vs naive ordering
  - The numbers must come from real runs on this VM. Paste the raw JSON into the task report.

- [ ] **Step 1: Write the failing tests:**
  - `TestSummarize_Percentiles`: durations 1..100 ms → P50 = 50 ms, P99 = 99 ms, Mean = 50.5 ms.
  - `TestSummarize_Single`
  - `TestSummarize_Empty`: zero `Summary`, no panic.
  - `TestSummarize_MBps`
- [ ] **Step 2:** Run them and confirm they fail.
- [ ] **Step 3:** Implement. `bash -n scripts/bench.sh`.
- [ ] **Step 4:** Run `make bench` (without netem unless passwordless sudo works; say which in the doc), fill `EVALUATION.md`, and check all gates are green.
- [ ] **Step 5:** Commit `feat(bench): dfs-bench and fan-out vs pipeline evaluation`.

---

## Finish
1. Run a whole-branch review on opus for this plan's range, then do a single fix wave and one scoped re-review.
2. Write `docs/superpowers/plans/2026-12-04-plan4-followups.md`. It carries forward:
   - Docker chaos (`scripts/chaos.sh`) → Plan 7
   - latency-aware bench and the G2 zone clause → Plan 5
   - pairwise partitions
3. Report to the user. Do not push or merge.
