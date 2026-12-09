# Plan 4 follow-ups

These are the minor and parked findings left after Plan 4 (guarantees, the in-process chaos harness, and `dfs-bench`). The final whole-branch review triaged each one as safe to defer. Later plans pick them up.

The final fix wave already resolved these:
- node RPCs (`ReportRepairResult`, `RegisterNode`, `Heartbeat`, `DeregisterNode`) answered from a new leader's stale FSM: they now wait, once per term, for the same catch-up as reads, through the leader-local components' readiness
- `CheckNoFalseDeaths` sampling every 500 ms and skipping failed polls silently: it now also samples every running metadata FSM every 50 ms, logs and counts failed polls, and fails a run whose samples cover less than 90% of the judged window or whose polls all failed
- a repair re-dispatch swallowed while an older dispatch's report was being retried: the in-flight slot is released once the copy ends
- `NodeRegistered` taking the planning lock on the RPC path
- deletes never required to drain in chaos: `CheckDeletesReclaimed` requires 0 `deleting` chunks by the deadline
- a run with no acknowledged Put, or only ambiguous operations, passing every check: `CheckNonVacuous` sets a floor (20 acknowledged Puts, 200 definite operations)
- the flake in `TestInvariants_QuarantinedButNotRepaired`, `flipOrder` re-flipping a workload chunk, an eagerly evaluated failure message in the chaos repair test, stale comments (`RegisterPending`, the repair report timing fields), wrong guarantee numbers in `EVALUATION.md`, the internal ruling number in `GUARANTEES.md`, and import grouping in `storage/replication/repair_test.go`
- `bench.sh` rejecting its own default label for refs like `HEAD~1`, and `SAFE_REF` not validated before `rm -rf`
- the `SEEDS=1-20` acceptance predating the final fix wave: `make chaos SEEDS=1-20` passed 140/140 at `4eafe57`, with the new checks, and every run had `liveness=100.0%` (see `EVALUATION.md`, "Chaos acceptance")

## Plan 5 (topology and latency-aware placement)
- **Latency-aware bench and Guarantee 2's zone clause.** The bench's latency-aware vs naive chain ordering, and Guarantee 2's zone-spread clause, need topology. `GUARANTEES.md` marks the clause "pending Plan 5".
- **Download replica order is never shuffled (read hot-spotting).** The client reads each chunk from its replicas in placement order, so one node serves most reads (17 of 20 in the bench). Shuffle or latency-order the replicas.
- **Placement puts all chunks of one upload on the same 3 nodes.** Placement ranks the nodes once per upload. Flips in chaos concentrate on those nodes for the same reason.

## Plan 7 (packaging and deployment)
- **Docker chaos (`scripts/chaos.sh`).** Chaos against real containers, with `docker kill` and `tc netem`, moved to the deploy plan (milestone M8): there is no Docker on the dev VM, and the compose file gets rewritten there.

## Chaos harness
- **Pairwise partitions.** Partitions isolate whole nodes. Pairwise or asymmetric ones (an old leader that keeps one follower) need a way for a gRPC server to tell which peer is calling.
- **An exhaustive Guarantee 5 observer.** `CheckNoFalseDeaths` samples FSMs every 50 ms, so a dead mark undone within one interval can go unseen. Reading the raft log (every `MarkNodeDead` entry within the window) would see them all.
- **`isolate-leader` end-state coverage.** At the end of an `isolate-leader` run, few files are left to verify (0–9 per seed in the `4eafe57` acceptance). Upload files before the faults and hold them through the faults, so the end state checks more acknowledged data.
- **One deadline for all checks.** The 90 s convergence deadline is shared, so a slow first check leaves less time to the later ones.
- **Reproducibility.** A seed reproduces the fault schedule only approximately (documented in `GUARANTEES.md`).
- **Cluster accessors.** `Cluster.Store` can be used after close during a concurrent `RestartStorage` (call it only after the injector stops). `RestartMeta` holds the cluster lock for up to ~10 s, which blocks the other accessors; the FSM sampler avoids it with `TryLock`. `LeaderFSM` takes the lock in two sections.
- **Injector logging.** No-op actions are not logged. In-flight streams are cut only at their next message. The injector's `t.Logf` must stop before test cleanup.
- **Workload model.** A Delete does not remove unknown-FileID entries; it relies on Stat before Delete. Document it.
- **Diagnostics.** The `CheckReplication` dump omits lost chunks and truncates past 1000 repair jobs. A direct `go test` run appends to `summary.txt` across runs.
- **Test gaps.** The read-barrier test has no multi-term case. The `raftnet` test comment promises a dial-after-close check it does not make. `testutil`: `WithMetaAppOptions` is silently ignored outside the cluster constructors, and seeds are stale after a restart.

## Metadata and storage
- **Heartbeats during a new leader's catch-up are not observed.** `metadata/server/node_handlers.go` `Heartbeat` calls `Watcher.Observe` after `awaitApplied`, so a heartbeat that arrives while a new leader catches up is not recorded. If catch-up takes longer than `DeadTimeout` (30 s in production), the first watcher sweep after readiness can mark live nodes dead. The fix is one line: call `Observe` before `awaitApplied`. `Observe` is leader-local and reads no FSM state. Found in the final re-review and parked, because the process allows a single fix wave.
- **A re-registration requeues jobs a live process still holds.** On the pending-registration and NotFound paths the storage process is not new, yet its in-progress source jobs are requeued. Send a boot timestamp with `RegisterNode` and requeue only for a new process.
- **The catch-up wait has no singleflight.** On a new leader, each node RPC and read that arrives before catch-up issues its own raft barrier.
- **Write paths that read the FSM before proposing.** `CreateFile` (its duplicate check and placement) and `CommitChunk` (its `ReplicaView`) still read without the per-term wait. The FSM's `Apply` decides their outcome, so a stale read costs at most a doomed proposal or a placement on a stale node list. Audit them.
- **Storage heartbeats.** The pending-registration retry resends the full chunk list on every beat. `handleSendError`'s `RegisterWithMetadata` has no RPC timeout.
- **`TestLeaderCrash_ClientRecovers` flakes** (pre-existing). A raft split vote can outlast the client's retry budget.

## Bench
- **`bench.sh` dirty detection** ignores untracked files: a `HEAD` run with new, uncommitted files is labelled clean.

## Docs and comments
- **Parked doc and comment nits.**
  - The 50 ms detection claim, in the `LivenessSampleInterval` comment (`integration/chaos/invariants.go`) and Guarantee 5 in `GUARANTEES.md`, should say "within one sample gap, with gaps up to 100 ms counted as covered". Guarantee 5 also still cites coverage from `make chaos SEEDS=1-3`.
  - The `RunningMetaFSMs` comment is inaccurate during a kill.
  - Duplicate death records are cosmetic.
  - Code comments still cite internal review labels ("R15", "Review Focus 4") in `integration/chaos/runner.go` and `integration/chaos/invariants.go`.
