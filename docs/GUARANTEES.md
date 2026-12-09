# Guarantees

This file states the eight guarantees the system makes, and for each one:

- its scope (what it assumes)
- the tests that check it
- what those tests do not cover

Every deterministic test named here exists and passed when this file was last updated. The chaos scenarios (`TestChaos`) are judged by acceptance runs, whose results are in [docs/EVALUATION.md, "Chaos acceptance"](EVALUATION.md#chaos-acceptance). Package paths are relative to the repository root. Tests in `integration/...` need a build tag:

| What | Tag | Command |
|---|---|---|
| Unit tests | none | `go test -race ./...` |
| Integration tests (in-process clusters), including the chaos harness's own tests and `TestChaosSmoke` | `integration` | `go test -tags integration -race -timeout 600s ./integration/...` |
| Chaos scenarios (`TestChaos`) | `chaos` | `make chaos [SEEDS=1-20] [SEED=n SCENARIO=name]` |

## The chaos harness

`integration/chaos` runs seeded fault scenarios against an in-process cluster:

- **Cluster:** 3 metadata nodes and 5 storage nodes, with RF 3, write quorum W 2 and 128 KiB chunks. It runs on fast test timings (`FastLiveness`, `FastStorage`), where a node turns suspect after 1 s and dead after 3 s.
- **Workload:** 4 workers, each with 8 names, run Put (CreateFile, then the upload, then CommitFile, through the SDK), Stat, Delete and List. Payloads are random sizes from 0 to 300 KiB. Every operation goes into a history. An operation whose outcome is unknown, such as a timeout or Unavailable in the middle of a fault, is recorded as ambiguous, never as failed.
- **Faults:** the workload runs under faults for 25 s. One fault action comes every 2–4 s and is healed 1–3 s later. Then everything is healed, and the workload runs on for a 5 s quiet tail with no faults.
- **Fault budget:** at most 1 metadata node and 2 storage nodes are down or isolated at once.
- **Pinned file:** each run uploads one extra file that is never deleted, so that flipped bytes outlive the workload's deletes.
- **After the run:** the workers stop, and the checks below run, with a 90 s deadline for the cluster to converge.

| Scenario | Fault actions |
|---|---|
| `kill-storage` | kill a storage node; restart it on the same data directory |
| `isolate-storage` | isolate a storage node: it can neither serve nor send gRPC |
| `isolate-leader` | isolate the metadata leader: no gRPC, and its raft transport refuses to dial or accept |
| `kill-meta` | kill a metadata node; restart it on the same raft data (and, when it is free, the same gRPC port) |
| `slow-link` | add 200–800 ms to every gRPC call a node serves or sends |
| `flip-byte` | flip one byte of a chunk file on a storage node's disk |
| `mixed` | all of the above |

| Check | What it requires |
|---|---|
| **Porcupine** | The history is linearizable against a file-namespace model. The check is partitioned per name. |
| `CheckDownloads` | Every name holds a file that the history allows, or none if that is allowed. Each file it holds downloads through the SDK with the SHA-256 of the Put that wrote it. The pinned file downloads intact too. |
| `CheckReplication` | ClusterStatus reports 0 under-replicated, 0 lost and 0 allocated chunks. |
| `CheckNoOrphans` | Every chunk a storage node stores is one the leader's FSM lists on that node. |
| `CheckDeletesReclaimed` | ClusterStatus reports 0 `deleting` chunks: the FSM recorded every replica of every deleted file's chunks as gone. |
| `CheckFlipsRepaired` | Every flipped chunk that is still live has a sound replica set: at least RF serving replicas, each present and passing verification. The flipped node is either not listed, or listed again with a copy that verifies. Before this check, the harness forces a read of every replica of each flipped chunk (`ReadFlippedReplicas`), because only a read finds corruption. |
| `CheckNoFalseDeaths` | No storage node that was never killed or isolated is marked dead during the fault phase and the quiet tail. The runner samples the storage node statuses in every running metadata FSM every 50 ms, and polls ClusterStatus every 500 ms. The samples must cover at least 90% of that window, and at least one poll must succeed. |
| `CheckNonVacuous` | The run's workload reached a floor: at least 20 acknowledged Puts and 200 operations with a definite outcome. Below it, the other checks judge too little to mean anything. |

**Acceptance:** `make chaos SEEDS=1-20` runs every scenario with seeds 1 to 20, which is 140 runs. It appends one result line per run to `integration/chaos/out/summary.txt`, and ends with a pass total. That file is gitignored. Acceptance results are recorded in [docs/EVALUATION.md, "Chaos acceptance"](EVALUATION.md#chaos-acceptance). Runs of the harness, the acceptance runs among them, found the production bugs listed under "Found by chaos" in Guarantees 1, 2 and 6.

A failed run prints `make chaos SEED=<n> SCENARIO=<name>` and saves the following to `integration/chaos/out/<scenario>-<seed>/`:

- the history, as `history.json` plus a Porcupine visualization
- the fault log
- the failures

### Guarantees by chaos scenario

Every scenario runs every check. This table shows the scenarios that put stress on each guarantee, and the checks that judge it.

| Guarantee | Scenarios that stress it | Judged by |
|---|---|---|
| 1. Linearizable metadata, tolerates ⌊(n−1)/2⌋ failures | `kill-meta`, `isolate-leader`, `mixed` (all 7 run Porcupine) | Porcupine |
| 2. Upload ack means ≥W fsynced, verified replicas | `kill-storage`, `isolate-storage`, `slow-link`, `mixed` | `CheckDownloads`, Porcupine (acked Puts) |
| 3. No undetected corrupt byte | `flip-byte`, `mixed` | `CheckDownloads`, `CheckFlipsRepaired` |
| 4. Atomic visibility, immutable files | all 7 | Porcupine, `CheckDownloads` |
| 5. No false death on leader change | `isolate-leader`, `kill-meta`, `mixed` | `CheckNoFalseDeaths` |
| 6. Back to RF after under-replication | `kill-storage`, `isolate-storage`, `flip-byte`, `mixed` | `CheckReplication`, `CheckFlipsRepaired` |
| 7. Deleted and abandoned data reclaimed | all 7 (the workload deletes constantly) | `CheckDeletesReclaimed`, `CheckNoOrphans`, `CheckReplication` (0 allocated) |
| 8. Mutating RPCs safe to retry | `kill-meta`, `isolate-leader`, `mixed` (where ambiguous operations occur) | Porcupine, `CheckDownloads`, `CheckNoOrphans` |

### Limits of the whole harness

- **Partitions isolate whole nodes.** An isolated node is cut off from everyone. There are no pairwise or asymmetric partitions, because a gRPC server cannot tell which peer is calling. For example, there is no partition where an old leader keeps one follower.
- **Slow links slow gRPC only, not raft traffic.**
- **In-process only.** Killing a node stops it inside the test process, not the operating system: the page cache survives, and nothing simulates power loss. Chaos against real containers, with `docker kill` and `tc netem`, is deferred to the deployment plan (Plan 7, milestone M8).
- **Seeds reproduce the fault schedule only approximately.** Fault kinds, targets and intervals come from the seeded RNG, but their effect depends on timing: which node is leader, which chunks a node holds, which operations are in flight. The saved history and fault log are the reliable record of a run.
- **Fast test timings.** The harness runs on test timings: heartbeats every 200 ms, a node dead after 3 s. No fault test runs at production timings (3 s heartbeats, dead after 30 s).
- **Fixed sizes.** Clusters have 3 metadata nodes and 5 storage nodes, and each run lasts 25 s plus the 5 s tail.

---

## 1. Metadata ops are linearizable and tolerate ⌊(n−1)/2⌋ metadata failures.

**Scope:**
- The metadata ops are CreateFile, CommitFile, DeleteFile, StatFile and ListFiles. Reads are served by the leader after it confirms its leadership. The first read of each term also waits for a raft barrier.
- With n = 3, the cluster tolerates one metadata node down or isolated at a time.
- When it loses its majority, the cluster is meant to lose availability (operations fail), never safety.

**Checked by:**
- `metadata/server` `TestReads_WaitForCommittedEntriesOfEarlierLeaders`
- `metadata/server` `TestVerifyLeader_FailureMatchesLeaderRedirect`
- `metadata` `TestRaftProposer_LeaderOnlyOnceCaughtUp`
- `metadata/leadership` `TestReadiness_NotLeaderUntilCaughtUp`, `TestReadiness_NewTermNeedsNewCatchUp`, `TestReadiness_TermChangeDuringBarrierIsNotReady`
- `metadata/fsm` `TestCreateFile_RejectsDuplicateName`, `TestNameIndex_RebuiltOnRestore`, `TestSnapshot_RoundTrip`
- `integration/failover` `TestFollowerRedirect_ReturnsFailedPrecondition`, `TestFollowerCrash_ClusterSurvives`, `TestFollowerCrash_MultipleFollowers`, `TestLeaderCrash_ReadAfterFailover`, `TestLeaderCrash_UploadAndListConsistency`, `TestLeaderCrash_DeleteAfterFailover`, `TestLeadershipTransfers_SuccessiveCrashes`, `TestRestartMetaNode_RejoinsCluster`, `TestAllMetaNodesCrash_OperationsFail`
- `integration/chaos` (the checker itself) `TestModel_StaleStatIsViolation`, `TestModel_PartitionedListCatchesStaleName`, `TestModel_PartitionKeepsCrossNameViolations`, `TestRunner_LinearizabilityViolationFails`, `TestIsolateLeader_NewLeaderElected`
- Chaos: Porcupine in every scenario, especially `kill-meta`, `isolate-leader` and `mixed`. `TestChaosSmoke` runs `mixed` seed 1 in the integration gate.

**Found by chaos:** a restarted node that won the election answered a Stat from its FSM before it had applied the entries an earlier leader had committed. The Stat returned a file deleted 10 s earlier by an acknowledged Delete, which is a stale read. The fix (4f828b4) makes the first read of each term wait for a raft barrier. The regression test is `TestReads_WaitForCommittedEntriesOfEarlierLeaders`.

**Not covered:**
- **List snapshots across names.** The checker partitions the history per name. Each List becomes a separate "present or absent" observation for each name. So a List that is correct for each name but no consistent snapshot across names would pass.
- **Read RPCs outside the model.** Only Put, Stat, Delete and List are in the model. GetFile, GetChunkLocations and the admin RPCs are not.
- **Exceeding the tolerance.** The chaos fault budget never takes down more than ⌊(3−1)/2⌋ = 1 metadata node. Losing the majority is tested only for availability, in `TestFollowerCrash_MultipleFollowers` and `TestAllMetaNodesCrash_OperationsFail`. Cluster sizes other than 3 are not tested.
- **Partitions:** see the harness limits above. Leader isolation is whole-node.
- **Thin end-of-run coverage under `isolate-leader`.** Each isolation fails the Puts in flight, and their names are retired for a while. So at the end of a run, only a few files are left to download. During the run, Porcupine still checks every acknowledged Put against every Stat and List. The per-seed counts are in [docs/EVALUATION.md, "Chaos acceptance"](EVALUATION.md#chaos-acceptance).

## 2. An upload ack means every chunk is fsynced and checksum-verified on ≥W replicas, spread across distinct zones when available.

**Scope:**
- The ack is the SDK's Upload or UploadReader returning success, after CommitFile.
- Each chunk is committed only with the nodes that confirmed it, at least W of them. A node confirms only after it has verified the chunk's SHA-256, fsynced the chunk file and its directory, and renamed the file into place.
- Chunks committed below RF are repaired up to RF (Guarantee 6).

**Checked by:**
- `integration/meta_storage` `TestUploadAck_ChunksVerifiedOnAtLeastW`, `TestPipeline_MidStreamFailure_ReplacesNode`, `TestPipeline_CommitWThenRepairToRF`, `TestChunkVerifyAfterUpload`
- `metadata/fsm` `TestCommitChunk_RejectsBelowMinReplicas`, `TestCommitChunk_RejectsDifferentChecksum`
- `metadata/server` `TestCommitChunk_BelowWResourceExhausted`, `TestCreateFile_BelowWResourceExhausted`, `TestCreateFile_PartialPlacementAtLeastW`
- `client/internal/service` `TestUploadChunk_BelowWFails`, `TestUploadChunk_NoReplacementCommitsW`, `TestUploadChunk_MidStreamFailureReplaces`, `TestUploadChunk_PartialFinalCommitsConfirmed`
- `storage/pipeline` `TestStage_FinalAckAfterCommit`, `TestStage_SHAMismatch`, `TestStage_CRCMismatchBlamesReceiver`
- `storage/chunk` `TestChunkWriter_ChecksumMismatch`
- `storage/server` `TestWriteChunk_ChecksumMismatch`, `TestWriteChunk_FinalAckCarriesChecksum`
- `storage/service` `TestHeartbeatSender_RetriesFailedStartupRegistration`
- Chaos: `CheckDownloads` in every scenario, especially `kill-storage`, `isolate-storage`, `slow-link` and `mixed`. Every Put the history shows as acknowledged, and not deleted since, must download with its SHA-256.

**Found by chaos:** a storage node restarted on a new address, and its one registration at startup failed while it was isolated. Its heartbeats by ID kept succeeding, so it never registered again. Metadata kept sending reads and repairs to its old, dead address. The fix (bf34c42) has each heartbeat retry the registration until it succeeds. The regression test is `TestHeartbeatSender_RetriesFailedStartupRegistration`.

**Not covered:**
- **The zone clause is pending Plan 5 (topology).** Nodes report a location (`metadata/server` `TestRegisterNode_StoresLocation`), but placement does not use it to spread replicas across zones yet.
- **Durability across power loss.** The fsyncs are in the code: `storage/chunk/writer.go` (`Finalize`) and `storage/store/commit.go` (`syncDir`). But no test simulates power loss or a failing fsync. In-process kills leave the operating system's page cache intact.
- **The replica count at ack time under chaos.** Chaos checks the consequence, that acked data survives and downloads intact. It does not check that W replicas existed at the moment of the ack. `TestUploadAck_ChunksVerifiedOnAtLeastW` checks that directly.
- **Placement concentration.** Placement puts every chunk of one upload on the same 3 nodes, so chaos faults land on chunk sets that are correlated.

## 3. A corrupt byte is never returned undetected (block CRC32C plus chunk SHA-256).

**Scope:**
- Every stored chunk carries per-block CRC32C checksums and a whole-chunk SHA-256. A legacy chunk without block checksums has its SHA-256 verified on read instead.
- Storage nodes verify the blocks on every read. Corruption returns an error, and the node quarantines the replica and reports it to metadata.
- The client verifies each chunk's SHA-256 and moves on to another replica on a mismatch.
- Detection happens on read. There is no background scrubber.

**Checked by:**
- `storage/chunk` `TestReader_CorruptBlock`, `TestReader_TruncatedChunkIsCorrupt`, `TestReader_LegacyChunkVerifiesSHA256`, `TestWriter_RecordsBlockCRCs`, `TestChunkWriter_ChecksumMismatch`
- `storage/server` `TestGetChunk_CorruptBlockQuarantinesAndReports`, `TestGetChunk_ChecksumPerFrame`, `TestVerifyChunk_WithWrongChecksum`
- `storage/store` `TestQuarantine_MovesFileAndForgetsChunk`, `TestCommit_DuplicateReplacesTruncatedFile`
- `storage/replication` `TestRepair_CorruptSourceQuarantinedNotSent`
- `storage/pipeline` `TestStage_CRCMismatchBlamesReceiver`, `TestStage_SHAMismatch`
- `internal/pipeline` `TestCRC_Castagnoli`
- `client/internal/service` `TestDownload_ChecksumMismatch_TriesDifferentReplica`, `TestDownload_AllReplicasFail`
- `integration/e2e` `TestClientE2E_ChecksumIntegrity`
- `integration/chaos` `TestFlipByte_DownloadStillCorrect`, `TestInvariants_FlippedReplicaRepair`, `TestInvariants_QuarantinedButNotRepaired`
- Chaos: `flip-byte` and `mixed`, judged by:
  - `CheckDownloads`: every download is SHA-verified end to end, against the data the Put wrote.
  - `CheckFlipsRepaired`: after a forced read of every replica, each flipped chunk that is still live has a sound replica set. Flips target the pinned file, so they outlive the workload's deletes. A `flip-byte` run fails if no flipped replica is still live to judge.

**Not covered:**
- **Unread replicas stay corrupt.** With no scrubber, a corrupt replica that nobody reads stays in place, and is counted as healthy, until a download, a repair copy or the harness's forced read touches it.
- **Corruption outside chunk data files.** Chaos flips single bytes in chunk data files only. It does not corrupt a node's chunk index or block metadata, the raft log, or FSM snapshots. Multi-byte and torn-write corruption are tested only through the truncated-chunk unit tests.
- **Bytes on the wire.** These are covered by per-frame CRC32C on writes, and by the per-frame checksums and client SHA-256 on reads. No test corrupts them in flight.

## 4. File visibility is atomic: readers never see a partial file. Files are immutable after commit.

**Scope:**
- A file becomes visible to StatFile, ListFiles and GetFile only when CommitFile applies. That requires every chunk to be committed.
- A file that is still being created, or has been deleted, is not found.
- No RPC overwrites or appends to a committed file. A chunk ID that is already stored with different content is rejected.

**Checked by:**
- `metadata/server` `TestStatFile_NotFoundWhileCreatingOrAfterDelete`, `TestListFiles_OmitsUncommittedFiles`
- `metadata/fsm` `TestHandleCmdCommitFile`, `TestCommitFile_IdempotentWhenComplete`, `TestCommitFile_DeletedNotFound`, `TestCreateFile_RejectsDuplicateName`, `TestCommitChunk_RejectsDifferentChecksum`
- `storage/store` `TestCommit_ConflictDifferentHash`
- `storage/server` `TestWriteChunk_ConflictingContentRejected`
- `storage/pipeline` `TestStage_ConflictDifferentContent`
- `integration/meta_storage` `TestFileStatusWithoutCommitFile`, `TestFileStatusWithCommitFile`, `TestCommitFileBeforeAllChunksComplete`, `TestCreateFileDuplicate`
- `client/internal/service` `TestDownload_FailureKeepsExistingFile`
- `integration/chaos` (the checker itself) `TestModel_DefiniteFailedPutHasNoEffect`, `TestModel_StatWrongFileIDIsViolation`
- Chaos: every scenario.
  - Porcupine: a Stat or List may show a name only with the FileID of a Put that can explain it. A Put that definitely failed must never become visible.
  - `CheckDownloads`: a file that is visible at the end downloads whole, with its Put's SHA-256.

**Not covered:**
- **Stat compares FileIDs only.** The FSM stores no whole-file SHA-256 for SDK uploads, so Porcupine cannot see a content swap under the same FileID. Downloads verify the SHA-256, but only for files still present at the end of the run.
- **No downloads during faults.** The chaos workload reads only through Stat and List while faults are active. Content is checked in `CheckDownloads`, after the faults heal.
- **Immutability is structural.** It holds because no RPC can change a committed file. No test tries to change one.

## 5. A leader change never causes false node death or eviction.

**Scope:**
- A new leader treats every storage node as last seen at the moment it took over. So it cannot declare a node dead until a full dead timeout has passed with no heartbeat in its own term.
- Leader-local liveness state and pending deletes are dropped on a term change. Reports from the old term are asked for again.
- A dead mark carries the status the watcher saw, so a heartbeat that arrives in between cancels it.
- An evict never takes a chunk below its required durable count.

**Checked by:**
- `metadata/watcher` `TestSweep_NoDeathDuringLeadershipGrace`, `TestSweep_ResetsGraceOnLeadershipTransition`, `TestOnLeadershipGained_ClearsLastSeenAndResetsGrace`, `TestSweep_SkipsWhenNotLeader`, `TestSweep_DeadProposalExpectsTheStatusSeen`, `TestSweep_HeartbeatDuringSweepSparesNode`
- `metadata/fsm` `TestMarkNodeDead_ExpectStatus`, `TestEvict_RequireDurableAtLeast`
- `metadata/leadership` `TestComponentsWaitForCatchUp`
- `metadata/server` `TestHeartbeat_NewTermDropsLeaderLocalState`
- `metadata/reconcile` `TestWorker_FullReportNeededOncePerTerm`, `TestApplyFull_KeepsChunkCommittedAfterReport`
- `storage/service` `TestHeartbeatRPCTimeout`
- `integration/failover` `TestLeaderFailover_NoFalseNodeDeath`
- `integration/chaos` `TestCheckNoFalseDeaths`, `TestCheckNoFalseDeaths_SampledDeath`, `TestDeathSampler_Coverage`, `TestCheckNoFalseDeaths_NeedsObservations`
- Chaos: `CheckNoFalseDeaths` in every scenario. It judges two observers over the fault phase and the quiet tail:
  - **FSM samples.** Every 50 ms, the runner reads the storage node statuses in the FSM of every running, unisolated metadata node. Each of those FSMs holds only committed entries, so a sample needs no leader, and it never waits on a metadata restart. A dead mark made within the window, seen in any FSM, is a death. A dead mark that lasts 50 ms or more shows in at least one sample. Only the node's next heartbeat (every 200 ms) undoes a false death. The check fails if no sample succeeded, or if the samples cover less than 90% of the window. Time more than two intervals (100 ms) after the previous successful sample counts as uncovered. On the 2-vCPU dev VM, coverage was 100% in every run of `make chaos SEEDS=1-3`; each summary line reports it as `liveness=`.
  - **ClusterStatus polls.** Every 500 ms, the runner polls ClusterStatus, as an operator would. It logs and counts failed polls, and fails the check if none succeeded.
  - Only `isolate-leader`, `kill-meta` and `mixed` change the leader. `slow-link` slows gRPC, not raft, so its leader never changes. There, `CheckNoFalseDeaths` checks a related property: added latency causes no false deaths.

**Related finding by chaos:** `CheckNoFalseDeaths` in `slow-link` found this. It is a latency-induced false death, not a leader-change case, and it occurs at test timings only. The heartbeat RPC timeout was one interval long. That is 200 ms under `FastStorage`, so any slow link blocked heartbeats entirely, and nodes were marked dead falsely. The timeout is now `min(10s, max(interval, 2s))`. The production default (3 s) is unchanged. The test is `TestHeartbeatRPCTimeout`.

**Not covered:**
- **Deaths shorter than a sample.** A dead mark that a revival undoes within one 50 ms sample interval can go unseen: one made just before the node's next heartbeat arrives. No observer reads the raft log itself, which would see every dead mark.
- **The judged window.** Deaths are judged over the fault phase and the 5 s quiet tail only. The liveness poller stops with the workers, before the checks. On a 2-CPU machine, the in-process linearizability check can starve heartbeats past the 3 s test dead timeout, and that would be a harness artifact. So a false death during the 90 s convergence window would go unseen. `CheckReplication` still requires the cluster to converge.
- **Nodes that were faulted.** A node that was ever killed or isolated is excluded for the whole run, so a false death of that node after it healed is not flagged.
- **Eviction under chaos.** `CheckNoFalseDeaths` looks at deaths only. In chaos, false evictions show up only indirectly, through `CheckReplication` and `CheckDownloads`. `TestLeaderFailover_NoFalseNodeDeath` checks directly that every chunk keeps its 3 replicas through a leader change.
- **Production timings.** These are not exercised by chaos.

## 6. Under-replicated chunks get back to RF within `DeadTimeout + repair time`, given a source and capacity.

**Scope:**
- **Given a source and capacity:** at least one live replica that verifies, and enough live nodes with free space to hold RF copies.
- **With no source:** the chunk is marked lost.
- **Without capacity:** the chunk stays under-replicated until capacity returns.
- Repair is triggered in three ways: when a node turns dead (after `DeadTimeout`), when a chunk is committed below RF, when a corrupt replica is reported. A periodic rescan also finds under-replicated chunks.

**Checked by:**
- `integration/meta_storage` `TestRepairAfterNodeDeathConverges`, `TestUnderReplicationDetected`, `TestUnderReplicationTriggersRepair`, `TestRepairDoesNotLoop`, `TestPipeline_CommitWThenRepairToRF`, `TestDeadNodeRevival_RestoresReplicas`, `TestListRepairJobs_AfterNodeKill`, `TestPlacementExcludesFullNodes`
- `metadata/scheduler` `TestTriggerRepair_EvictsDeadNodeAndSchedules`, `TestTick_RescanFindsUnderReplicated`, `TestSchedule_DeficitAccountsForActiveJobs`, `TestSchedule_NoLiveReplicasMarksChunkLost`, `TestTick_TimesOutInProgress`, `TestTick_RetriesFailedAfterBackoff`, `TestTick_ReclaimsPendingJobWithDeadSource`, `TestTick_AbandonsAfterMaxAttempts`, `TestOnJobComplete_SuccessAddsReplica`, `TestNodeRegistered_RequeuesItsDispatchedJobs`, `TestNodeRegistered_DoesNotWaitForPlanning`
- `metadata/watcher` `TestSweep_SuspectThenDead`
- `metadata/reconcile` `TestHeld_LostChunkIsRecovered`, `TestApplyFull_RevivedNodeRestoresReplica`
- `metadata/server` `TestReportRepairResult_WaitsForCommittedEntriesOfEarlierLeaders`, `TestRegisterNode_RequeuesLostSourceJobsBeforeCatchUp`, `TestHeartbeat_WaitsForCommittedEntriesOfEarlierLeaders`
- `storage/replication` `TestRepair_CopiesAndReportsWithToken`, `TestRepair_CorruptSourceQuarantinedNotSent`, `TestRepair_ReportRetriedUntilRecorded`, `TestRepair_ReportNotRetriedForUnknownJob`, `TestRepair_RedispatchDuringPendingReportRuns`
- `storage/service` `TestHeartbeatSender_RetriesFailedStartupRegistration`
- `integration/chaos` `TestRepair_SourceRestartLosesDispatchedJob`, `TestInvariants_FlippedReplicaRepair`
- Chaos: `CheckReplication`, and `CheckFlipsRepaired` after flips, in every scenario, especially `kill-storage`, `isolate-storage`, `flip-byte` and `mixed`.

**Found by chaos:**
- **A storage node that never registered again.** This is the same bug as under Guarantee 2 (bf34c42). Repairs were sent to the node's old, dead address until the convergence deadline. The test is `TestHeartbeatSender_RetriesFailedStartupRegistration`.
- **A repair job lost with its source's memory.** A dispatched repair job lived only in its source node's memory. If the source restarted within `DeadTimeout`, the node never turned dead and stayed a valid source. The job then stayed in progress until the 2-minute job timeout, and blocked every other repair of that chunk. The fix (35b046a) requeues a node's in-progress source jobs when the node registers. The tests are `TestRepair_SourceRestartLosesDispatchedJob` and `TestNodeRegistered_RequeuesItsDispatchedJobs`.
  - The cause was inferred from a `kill-storage` seed 4 acceptance failure, a chunk still under-replicated after 90 s, which did not reproduce in 13 reruns. On a failure, `CheckReplication` now dumps the chunks below RF.
- **A repair result lost in a leader election.** A storage node sent each repair result report once, with 3 short tries, and only logged a failure. A report lost during a leader election left its job in progress until the 2-minute job timeout, blocking other repair of that chunk. The source had not restarted, so the previous fix did not apply. This was found in `mixed` seed 5. The fix (fcae7be) retries the report with backoff (200 ms, doubling to 5 s) for up to 1 minute, until metadata records it, no longer knows the job, or rejects it. Retrying is safe because metadata ignores duplicate and stale reports. The regression test is `TestRepair_ReportRetriedUntilRecorded`.

**Found in review:**
- **Node RPCs answered from a stale FSM.** A newly elected leader may not yet have applied the entries an earlier leader committed. `ReportRepairResult`, `RegisterNode`, `Heartbeat` and `DeregisterNode` checked only that the node leads before they read the FSM. So a new leader could answer a repair report NotFound, which the source treats as final, or ignore it as a report for an earlier dispatch. Either way the job waited out the 2-minute job timeout. A heartbeat could get NotFound and force a needless re-registration. A registration's requeue of the node's lost repair jobs was skipped while the leader caught up. These RPCs now wait, once per term, for the same catch-up that reads wait for (the raft barrier of 4f828b4, `TestReads_WaitForCommittedEntriesOfEarlierLeaders`). The wait goes through the leader-local components' readiness, so the repair scheduler acts as soon as the RPC goes on. The tests are `TestReportRepairResult_WaitsForCommittedEntriesOfEarlierLeaders`, `TestHeartbeat_WaitsForCommittedEntriesOfEarlierLeaders` and `TestRegisterNode_RequeuesLostSourceJobsBeforeCatchUp`.
- **A re-dispatch swallowed during a report retry.** A storage node held a repair's in-flight slot (chunk and target) through the report retries, up to 1 minute. A newer dispatch of the same chunk to the same target was dropped as a duplicate, and was never reported. The slot is now released once the copy ends, before the report. The test is `TestRepair_RedispatchDuringPendingReportRuns`.

**Not covered:**
- **The time bound itself.** No test measures repair time against `DeadTimeout + repair time`. Chaos requires convergence within a fixed 90 s after the workload stops, at test timings.
- **Death-driven repair in chaos.** Faults heal after 1–3 s, and a node turns dead after 3 s. So not every storage fault reaches a death and a death-driven repair. In chaos, under-replication also comes from W-commits, cut pipelines and quarantined replicas. The deterministic tests above cover the full path from death to repair.
- **Long leader outages.** A metadata outage longer than the 1-minute report retry still stalls a repair until the 2-minute job timeout.
- **Exhausted repairs.** No test checks how, or how fast, a chunk gets back to RF after its repair job is abandoned at the maximum number of attempts (`TestTick_AbandonsAfterMaxAttempts`).

## 7. Deleted and abandoned data is eventually reclaimed.

**Scope:**
- **Deletes:** DeleteFile marks a file's chunks `deleting`. Storage nodes get delete instructions on their heartbeats, and the record is purged once no replica remains.
- **Abandoned uploads:** an upload with no activity for the upload lease is collected.
- **Strays:** chunks that a node holds but metadata does not want are deleted when the node's block report is reconciled. Temporary files are removed on abort and on restart.
- "Eventually" has no stated bound.

**Checked by:**
- `integration/meta_storage` `TestDelete_ReclaimsStorage`, `TestAbandonedUpload_Expires`, `TestReupload_SameNameAfterDelete`
- `metadata/gc` `TestTick_ExpiresAbandonedUploads`, `TestTick_LeaseRunsFromLastActivity`, `TestTick_KeepsFreshUploads`, `TestTick_CommitRacingCollectionKeepsFile`
- `metadata/fsm` `TestDeleteFile_MarksChunksDeleting`, `TestEvict_PurgesDeletingChunkAndFile`, `TestExpiredUploads`, `TestDeletedFile_PurgeSurvivesSnapshotRestore`, `TestDeleteFile_CreatingWithNoReplicasPurgedImmediately`, `TestDeletingChunk_CommitIsNotFoundAndRecordsLateCopy`
- `metadata/reconcile` `TestHeld_UnknownChunkIsDeleted`, `TestHeld_DeletingChunkIsDeleted`, `TestHeld_CompleteUnlistedAtReplicationFactorIsDeleted`, `TestApplyFull_ReturningNodeDeletesChunksOfDeletedFile`
- `metadata/scheduler` `TestTriggerRepair_PurgesDeletingChunksOfDeadNode`
- `metadata/server` `TestHeartbeat_CarriesDeleteInstructions`
- `integration/chaos` `TestInvariants_DeletesReclaimed`
- `storage/service` `TestHeartbeat_ExecutesDeletes`, `TestHeartbeat_DeleteFailuresAreLeftForLaterInstruction`
- `storage/store` `TestRecover_RemovesTempFiles`
- `storage/chunk` `TestChunkWriter_Abort_CleansUpTempFile`
- Chaos, in every scenario:
  - `CheckNoOrphans`: no node stores a chunk the FSM does not list on it.
  - `CheckDeletesReclaimed`: no chunk is still `deleting`. So the FSM recorded every replica of every chunk the workload deleted as gone (deleted by its node, or purged when its node turned dead), and purged the deleted files' records. (`CheckNoOrphans` alone would pass with every delete pending, because a `deleting` chunk stays listed on its nodes.)
  - `CheckReplication`: it requires 0 `allocated` chunks, so the uploads that faults cut short must have been collected.

**Not covered:**
- **Quarantined replicas.** These are kept in `<data dir>/quarantine/` for inspection and are never reclaimed.
- **Nodes that never return.** A deleted chunk's replica on a node that stays dead is purged from the FSM, but its bytes on that disk are reclaimed only if the node comes back.
- **No time bound.** No test times reclamation against a bound.

## 8. Every mutating RPC is safe to retry.

**Scope:**
- A retried mutating RPC, whether or not its first attempt applied, leaves the same state as a single attempt. The retry answers success, or an answer the caller can recognize as "already done".
- **CreateFile:** the client supplies the FileID. A retry answers AlreadyExists, and the client then confirms the file is its own.
- **CommitChunk and CommitFile:** idempotent when the content is the same.
- **DeleteFile:** succeeds for an already-deleted or unknown ID.
- **WriteChunk:** an identical retry succeeds, and pipeline generations order competing attempts.
- **DeleteChunk:** idempotent.
- **Repair results:** the source retries its report until metadata records it. Late, duplicate or stale reports are ignored or credited once.
- **Heartbeats:** their deltas are restored on failure and resent.

**Checked by:**
- `metadata/fsm` `TestCommitChunk_IdempotentSameChecksum`, `TestCommitChunk_MinReplicasIgnoredOnRecommit`, `TestCommitFile_IdempotentWhenComplete`, `TestEvict_IdempotentWhenAbsent`
- `metadata/server` `TestReportRepairResult_WaitsForCommittedEntriesOfEarlierLeaders`, `TestDeleteFile_IsIdempotent`, `TestDeleteFile_TwiceSucceeds`, `TestDeleteFile_UnknownIDProposesAndSucceeds`, `TestRegisterMetadataNode_IdempotentNoNewLogEntry`, `TestCreateFile_DuplicateNameIsAlreadyExists`
- `metadata/scheduler` `TestOnJobComplete_StaleReportsAreIgnored`, `TestOnJobComplete_SuccessAfterTimeoutIsCredited`, `TestOnJobComplete_LateReportForEarlierDispatchIsIgnored`
- `storage/replication` `TestRepair_ReportRetriedUntilRecorded`
- `storage/server` `TestWriteChunk_IdenticalRetrySucceeds`, `TestDeleteChunk_Idempotent`
- `storage/store` `TestCommit_IdempotentSameHash`, `TestCommit_SameIdInFlightReturnsInProgress`
- `storage/chunk` `TestWriter_FinalizeIdenticalRetry`
- `storage/pipeline` `TestStage_StaleGenerationRejected`, `TestStage_NewerGenerationSupersedes`, `TestStage_StoredChunkSkipsSpaceCheck`
- `storage/service` `TestHeartbeat_RestoresDeltasOnFailure`
- `client/internal/service` `TestUploadChunk_CommitRetryIdempotent`, `TestUploadChunk_GenerationsIncreaseAcrossCalls`, `TestUpload_CreateFileLostResponse`, `TestResume_CreateFileLost`, `TestResume_AlreadyCommitted`
- `internal/leaderclient` `TestInvoke_RetryOnUnavailable`, `TestInvoke_LeaderRedirect_FollowsRedirect`
- `integration/meta_storage` `TestWriteChunkRetryAfterCommit_Succeeds`, `TestUpload_ResumeAfterInterrupt`
- `integration/chaos` (the checker itself) `TestClassify`, `TestModel_AmbiguousPutEitherWay`, `TestModel_AmbiguousDeleteMayLandLate`
- Chaos: `kill-meta`, `isolate-leader` and `mixed`.
  - These scenarios produce ambiguous operations; the per-seed counts are in [docs/EVALUATION.md, "Chaos acceptance"](EVALUATION.md#chaos-acceptance).
  - The SDK retries calls internally through leader changes. An operation whose outcome it cannot settle is recorded as ambiguous.
  - A retry that applied twice would show up as a violation in Porcupine, `CheckDownloads` or `CheckNoOrphans`.

**Not covered:**
- **RPCs with no retry-after-apply test.** No test retries `ReportCorruption`, `RegisterNode` or `DeregisterNode` after the first attempt applied. A `DeregisterNode` retried after it applied answers NotFound (`integration/meta_storage` `TestDeregisterNonexistentNodeFails`), so the caller must read NotFound as done.
- **CreateFile depends on the client.** A retried CreateFile is safe only because the client supplies the FileID and checks it. A different client that reused a name would get AlreadyExists.
- **A failed Put reserves its name.** A Put that failed after CreateFile keeps its name until the upload lease expires. A retry under the same name is refused until then. That is safe, but the name cannot be reused immediately.
- **Retries are judged by their outcomes.** Chaos does not count how many times each RPC was attempted.
