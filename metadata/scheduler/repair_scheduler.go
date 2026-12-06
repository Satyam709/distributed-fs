// Package scheduler implements the RepairScheduler, which runs on the Raft
// leader and keeps every complete chunk at its replication factor.
//
// All repair state lives in the replicated FSM as RepairJobs, so a new
// leader simply carries on from where the old one stopped. A job moves
//
//	pending → in-progress → done
//	   ↓           ↓
//	   └──→ failed → pending (retry after backoff) … → abandoned
//
// Jobs are dispatched to their source node on its heartbeat
// (DispatchForNode); the source copies the chunk to the target and reports
// the outcome (OnJobComplete). A periodic Tick reclaims stalled jobs,
// retries or abandons failed ones, plans nodes and chunks queued by
// RequestNodeRepair and RequestRepair, rescans for under-replicated chunks
// the event-driven paths missed, and prunes old finished jobs.
//
// Replicas are classified by fsm.ReplicaView. Only durable (alive or
// suspect) replicas count toward the replication factor, but a draining
// node remains a repair source: its replicas are copied first and evicted
// only once the chunk is at its replication factor without them.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/satyam709/distributed-fs/metadata/watcher"
)

const (
	defaultReplicationFactor = 3
	maxReplicationFactor     = 10

	// maxDispatchPerHeartbeat bounds how many repair instructions a single
	// heartbeat response carries; the rest go out on later heartbeats.
	maxDispatchPerHeartbeat = 32
)

// activeStatuses are the statuses of jobs still expected to produce a replica.
var activeStatuses = []fsm.RepairStatus{fsm.RepairStatusPending, fsm.RepairStatusInProgress}

// Proposer checks leadership and submits commands through Raft.
type Proposer = watcher.Proposer

// SchedulerConfig holds the RepairScheduler's policy and timing.
type SchedulerConfig struct {
	// ReplicationFactor is the target replica count per chunk. Values <= 0
	// select the default of 3; values above 10 are capped.
	ReplicationFactor int
	// MaxAttempts is how many failures a job may accumulate before it is
	// abandoned.
	MaxAttempts int
	// TickInterval is the period of the leader tick loop. Must be positive.
	TickInterval time.Duration
	// JobTimeout bounds how long a job may wait for dispatch, and how long a
	// dispatched job may run without a report, before it is failed.
	JobTimeout time.Duration
	// RescanInterval is how often a full scan for under-replicated chunks
	// and the pruning of finished jobs run.
	RescanInterval time.Duration
	// DoneRetention is how long done and abandoned jobs are kept.
	DoneRetention time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
}

// RepairScheduler schedules, dispatches and tracks chunk repair jobs. Every
// job lives in the FSM; the scheduler itself keeps only leader-local
// housekeeping (the rescan clock and the repair request queue). It is safe
// for concurrent use.
type RepairScheduler struct {
	proposer       Proposer
	fsm            *fsm.MetadataFSM
	sourceStrategy placement.PlacementStrategy // picks the replica to copy from
	targetStrategy placement.PlacementStrategy // picks the nodes to copy to
	cfg            SchedulerConfig
	logger         *logging.CLogger

	// planMu serialises planning (ticks, request handling, TriggerRepair)
	// so two callers cannot both see the same deficit and over-schedule a
	// chunk.
	// Dispatch, result handling and NodeRegistered's requeues need no
	// lock: they rely on the FSM's conditional job updates instead.
	planMu     sync.Mutex
	lastRescan time.Time // guarded by planMu; zero forces a rescan

	// The repair request queue: node IDs queued by RequestNodeRepair and
	// chunk IDs queued by RequestRepair, planned by the tick loop. It lets
	// RPC handlers ask for a repair without waiting on planMu behind a
	// running tick.
	reqMu     sync.Mutex
	reqNodes  map[string]struct{}
	reqChunks map[string]struct{}
	wake      chan struct{} // capacity 1: nudges the tick loop to drain requests

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewRepairScheduler constructs a RepairScheduler. src picks repair sources
// among a chunk's source replicas and dst picks repair targets among alive
// nodes. Call Start to run the tick loop.
func NewRepairScheduler(p Proposer, f *fsm.MetadataFSM, src, dst placement.PlacementStrategy, cfg SchedulerConfig) *RepairScheduler {
	if cfg.ReplicationFactor <= 0 {
		cfg.ReplicationFactor = defaultReplicationFactor
	}
	cfg.ReplicationFactor = min(cfg.ReplicationFactor, maxReplicationFactor)
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &RepairScheduler{
		proposer:       p,
		fsm:            f,
		sourceStrategy: src,
		targetStrategy: dst,
		cfg:            cfg,
		logger:         logging.NewCLogger().With("component", "RepairScheduler"),
		reqNodes:       make(map[string]struct{}),
		reqChunks:      make(map[string]struct{}),
		wake:           make(chan struct{}, 1),
	}
}

// Start launches the tick loop. It runs until ctx is cancelled or Stop is
// called. Ticks are no-ops while this node is not the leader, so nothing
// special is needed on leadership changes.
func (rs *RepairScheduler) Start(ctx context.Context) {
	ctx, rs.cancel = context.WithCancel(ctx)
	rs.wg.Add(1)
	go func() {
		defer rs.wg.Done()
		ticker := time.NewTicker(rs.cfg.TickInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				rs.tick(ctx)
			case <-rs.wake:
				rs.planRequested(ctx)
			}
		}
	}()
}

// Stop ends the tick loop and waits for an in-flight tick to finish. It is
// safe to call more than once, and without Start.
func (rs *RepairScheduler) Stop() {
	if rs.cancel != nil {
		rs.cancel()
	}
	rs.wg.Wait()
}

// Tick runs one scheduling round (see tick). It is exported for tests.
func (rs *RepairScheduler) Tick() {
	rs.tick(context.Background())
}

// tick runs one scheduling round on the leader: reclaim stalled jobs, retry
// or abandon failed ones, plan requested nodes and chunks, then, when due, rescan
// every chunk and prune old finished jobs. It stops early when ctx is done
// or leadership is lost.
func (rs *RepairScheduler) tick(ctx context.Context) {
	rs.planMu.Lock()
	defer rs.planMu.Unlock()

	if !rs.proposer.IsLeader() {
		// Requests are leader-local; a new leader rescans everything on its
		// first tick anyway, so reset the clock to make that prompt.
		rs.takeRequests()
		rs.lastRescan = time.Time{}
		return
	}

	now := rs.cfg.Now()
	rs.reclaimStalled(ctx, now)
	rs.retryOrAbandonFailed(ctx, now)
	rs.planRequestedLocked(ctx)
	if rs.lastRescan.IsZero() || now.Sub(rs.lastRescan) >= rs.cfg.RescanInterval {
		if rs.rescan(ctx) {
			rs.prune(now)
			rs.lastRescan = now
		}
	}
}

// stopping reports whether a tick should end early: on shutdown, or once
// leadership is lost and every further proposal would fail.
func (rs *RepairScheduler) stopping(ctx context.Context) bool {
	return ctx.Err() != nil || !rs.proposer.IsLeader()
}

// TriggerRepair re-replicates every chunk held by nodeID (see repairNode).
// It waits for any running tick; the node watcher calls it after marking
// a node dead. RPC handlers should use RequestNodeRepair instead.
func (rs *RepairScheduler) TriggerRepair(nodeID string) {
	rs.planMu.Lock()
	defer rs.planMu.Unlock()
	rs.repairNode(context.Background(), nodeID)
}

// RequestNodeRepair queues nodeID on the repair request queue and returns
// at once; the tick loop then handles it as TriggerRepair would.
func (rs *RepairScheduler) RequestNodeRepair(nodeID string) {
	rs.request(rs.reqNodes, nodeID)
}

// RequestRepair queues chunkID on the repair request queue and returns at
// once; the tick loop then plans it: jobs are created to cover its deficit
// if it is complete and under-replicated, counting its active jobs toward
// the replication factor, and a complete chunk with no source replica and
// no active job is marked lost.
func (rs *RepairScheduler) RequestRepair(chunkID string) {
	rs.request(rs.reqChunks, chunkID)
}

// request adds id to queue and wakes the tick loop, which plans the queue
// as soon as it is free; otherwise the next Tick does.
func (rs *RepairScheduler) request(queue map[string]struct{}, id string) {
	rs.reqMu.Lock()
	queue[id] = struct{}{}
	rs.reqMu.Unlock()
	select {
	case rs.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// takeRequests empties the repair request queue and returns its node and
// chunk IDs, each sorted.
func (rs *RepairScheduler) takeRequests() (nodeIDs, chunkIDs []string) {
	rs.reqMu.Lock()
	defer rs.reqMu.Unlock()
	nodeIDs = slices.Sorted(maps.Keys(rs.reqNodes))
	chunkIDs = slices.Sorted(maps.Keys(rs.reqChunks))
	clear(rs.reqNodes)
	clear(rs.reqChunks)
	return nodeIDs, chunkIDs
}

// planRequested plans the queued requests outside a full tick.
func (rs *RepairScheduler) planRequested(ctx context.Context) {
	rs.planMu.Lock()
	defer rs.planMu.Unlock()
	if !rs.proposer.IsLeader() {
		rs.takeRequests()
		return
	}
	rs.planRequestedLocked(ctx)
}

// planRequestedLocked handles every queued node, then plans every queued
// chunk. planMu must be held.
func (rs *RepairScheduler) planRequestedLocked(ctx context.Context) {
	nodeIDs, chunkIDs := rs.takeRequests()
	for _, nodeID := range nodeIDs {
		rs.repairNode(ctx, nodeID)
	}
	for _, chunkID := range chunkIDs {
		if rs.stopping(ctx) {
			return
		}
		rs.planChunk(chunkID, rs.fsm.ActiveRepairJobs(chunkID))
	}
}

// repairNode re-plans every chunk listed on nodeID. A dead node is evicted
// from each chunk first. A draining node is not: it stays a repair source
// and is evicted only once the chunk is at its replication factor without
// it (see evictDrained). planMu must be held.
func (rs *RepairScheduler) repairNode(ctx context.Context, nodeID string) {
	node, err := rs.fsm.GetNode(nodeID)
	if err != nil {
		rs.logger.Warn("cannot repair chunks of unknown node", "nodeID", nodeID, "err", err)
		return
	}
	chunkIDs, err := rs.fsm.GetChunksByNode(nodeID)
	if err != nil {
		rs.logger.Error("cannot list chunks of node", err, "nodeID", nodeID)
		return
	}
	evict := node.Status == fsm.NodeStatusDead
	for _, chunkID := range chunkIDs {
		if rs.stopping(ctx) {
			return
		}
		if evict {
			if err := rs.proposeEvict(chunkID, nodeID, "node is dead", 0); err != nil {
				rs.logger.Warn("failed to evict node from chunk", "chunkID", chunkID, "nodeID", nodeID, "err", err)
			}
		}
		rs.planChunk(chunkID, rs.fsm.ActiveRepairJobs(chunkID))
	}
}

// DispatchForNode hands up to maxDispatchPerHeartbeat of the node's pending
// jobs to it: each is marked in-progress and returned so the heartbeat
// response can carry it. A job is returned only if this call moved it, so
// concurrent heartbeats never dispatch a job twice. Jobs for chunks of
// deleted files are held back for the tick loop to close. Nothing is
// dispatched while this node is not the leader (see Proposer.IsLeader).
func (rs *RepairScheduler) DispatchForNode(nodeID string) []fsm.RepairJob {
	if !rs.proposer.IsLeader() {
		return nil
	}
	pending, err := rs.fsm.GetPendingJobsForNode(nodeID)
	if err != nil {
		rs.logger.Error("cannot list pending repair jobs", err, "nodeID", nodeID)
		return nil
	}

	now := rs.cfg.Now()
	dispatched := make([]fsm.RepairJob, 0, min(len(pending), maxDispatchPerHeartbeat))
	for _, job := range pending {
		if len(dispatched) == maxDispatchPerHeartbeat {
			break
		}
		if rs.chunkDeleted(job.ChunkID) {
			continue
		}
		upd := fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusInProgress, DispatchedAt: now}
		if err := rs.transition(job, now, upd); err != nil {
			// A conflict means another heartbeat or a tick moved the job first.
			if err = ignoreConflict(err); err != nil {
				rs.logger.Warn("failed to dispatch repair job", "jobID", job.JobID, "err", err)
			}
			continue
		}
		// Return the FSM's copy, so the dispatch token the node echoes back is
		// exactly the job's Dispatches as the FSM counted it.
		updated, err := rs.fsm.GetRepairJob(job.JobID)
		if err != nil {
			// The job timeout reclaims the in-progress job.
			rs.logger.Warn("cannot read dispatched repair job", "jobID", job.JobID, "err", err)
			continue
		}
		dispatched = append(dispatched, updated)
	}
	return dispatched
}

// NodeRegistered tells the scheduler that nodeID registered, which a
// storage node does when it starts: its repair queue is in memory, so any
// job dispatched to it as the source before is lost, and no report will
// come. Such in-progress jobs go back through the retry path at once
// (without spending an attempt) instead of waiting out JobTimeout: a node
// that restarted within the dead timeout never stops being a valid source,
// so nothing else reclaims them. A success the node still reports for one
// is accepted (see OnJobComplete). Nothing happens on a follower. Like
// dispatch and result handling, it takes no lock: it runs on the
// RegisterNode RPC path, and each requeue is conditional on the job still
// being in progress, so a tick that moved the job first wins.
func (rs *RepairScheduler) NodeRegistered(nodeID string) {
	if !rs.proposer.IsLeader() {
		return
	}
	jobs, _ := rs.fsm.GetJobsByStatus(fsm.RepairStatusInProgress)
	now := rs.cfg.Now()
	for _, job := range jobs {
		if job.SourceNodeID != nodeID {
			continue
		}
		rs.logger.Info("requeueing repair job of a restarted source", "jobID", job.JobID, "chunkID", job.ChunkID, "nodeID", nodeID)
		if err := ignoreConflict(rs.requeue(job, now, "source node restarted before reporting")); err != nil {
			rs.logger.Warn("failed to requeue repair job", "jobID", job.JobID, "err", err)
		}
	}
}

// RepairReport is a storage node's report on one dispatch of a repair job.
type RepairReport struct {
	JobID string
	// TargetNodeID and DispatchToken echo the dispatched instruction: the
	// job's target and its fsm.RepairJob.Dispatches at dispatch time. They
	// tie the report to that dispatch.
	TargetNodeID  string
	DispatchToken uint64
	Success       bool
	Error         string // why the repair failed; empty on success
}

// OnJobComplete records a storage node's report on a repair job. Success
// registers the target as a replica, evicts draining replicas the chunk no
// longer needs (see evictDrained), and then marks the job done; failure
// marks it failed with a retry backoff. Reports that no longer match the
// job's state are ignored: duplicates, reports for a job that has moved
// on, and reports for an earlier dispatch, whose copy went to a target
// the job may no longer have. A success for a chunk already purged with
// its deleted file closes the job. It returns fsm.ErrJobNotFound for an
// unknown job.
func (rs *RepairScheduler) OnJobComplete(r RepairReport) error {
	job, err := rs.fsm.GetRepairJob(r.JobID)
	if err != nil {
		return err
	}
	now := rs.cfg.Now()

	if r.TargetNodeID != job.TargetNodeID || r.DispatchToken != job.Dispatches {
		rs.logger.Debug("ignoring repair report for an earlier dispatch", "jobID", r.JobID,
			"target", r.TargetNodeID, "dispatch", r.DispatchToken,
			"currentTarget", job.TargetNodeID, "currentDispatch", job.Dispatches)
		return nil
	}
	// A success is still credible for a job that timed out: it keeps its
	// target and dispatch until a retry re-plans it.
	accepted := job.Status == fsm.RepairStatusInProgress ||
		(r.Success && job.Status == fsm.RepairStatusFailed)
	if !accepted {
		rs.logger.Info("ignoring stale repair report", "jobID", r.JobID, "status", job.Status, "success", r.Success)
		return nil
	}

	if !r.Success {
		return ignoreConflict(rs.fail(job, now, r.Error))
	}
	// Register the replica before closing the job. AddChunkReplica is
	// idempotent, and if closing fails the still-open job is resolved by a
	// later tick: it times out and its retry finds no deficit left. The
	// reverse order could lose the replica for good.
	err = rs.propose(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: job.ChunkID, NodeID: job.TargetNodeID})
	if errors.Is(err, fsm.ErrChunkNotFound) {
		// The chunk's file was deleted and the chunk already purged: the
		// copy is no longer wanted, so the report is not an error.
		rs.closeDeleted(job, now)
		return nil
	}
	if err != nil {
		return err
	}
	if st, ok := rs.loadRepairState(job.ChunkID); ok {
		rs.evictDrained(st)
	}
	return ignoreConflict(rs.transition(job, now, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusDone}))
}

// ignoreConflict drops ErrRepairJobConflict: the job changed state between
// our read and the proposal, so the decision is stale and safely skipped.
func ignoreConflict(err error) error {
	if errors.Is(err, fsm.ErrRepairJobConflict) {
		return nil
	}
	return err
}

// reclaimStalled closes active jobs for chunks of deleted files,
// and fails those that can no longer make progress (see stallReason),
// sending them through the normal retry path, which re-picks their source
// and target.
func (rs *RepairScheduler) reclaimStalled(ctx context.Context, now time.Time) {
	for _, status := range activeStatuses {
		jobs, _ := rs.fsm.GetJobsByStatus(status)
		for _, job := range jobs {
			if rs.stopping(ctx) {
				return
			}
			if rs.chunkDeleted(job.ChunkID) {
				rs.closeDeleted(job, now)
				continue
			}
			reason, delayed := rs.stallReason(job, now)
			if reason == "" {
				continue
			}
			rs.logger.Warn("reclaiming stalled repair job", "jobID", job.JobID, "chunkID", job.ChunkID,
				"status", job.Status, "reason", reason)
			reclaim := rs.fail
			if delayed {
				reclaim = rs.requeue
			}
			if err := ignoreConflict(reclaim(job, now, reason)); err != nil {
				rs.logger.Warn("failed to reclaim repair job", "jobID", job.JobID, "err", err)
			}
		}
	}
}

// retryOrAbandonFailed abandons failed jobs that ran out of attempts and
// re-plans those whose backoff has elapsed.
func (rs *RepairScheduler) retryOrAbandonFailed(ctx context.Context, now time.Time) {
	jobs, _ := rs.fsm.GetJobsByStatus(fsm.RepairStatusFailed)
	for _, job := range jobs {
		if rs.stopping(ctx) {
			return
		}
		switch {
		case job.Attempts >= uint64(rs.cfg.MaxAttempts):
			rs.abandon(job, now, job.Error)
		case !now.Before(job.NextAttemptAt):
			rs.retry(job, now)
		}
	}
}

// rescan plans every complete chunk, catching under-replication that no
// event reported (or that a previous leader never finished handling). It
// reports whether it covered every chunk.
func (rs *RepairScheduler) rescan(ctx context.Context) bool {
	active := make(map[string][]fsm.RepairJob)
	for _, status := range activeStatuses {
		jobs, _ := rs.fsm.GetJobsByStatus(status)
		for _, job := range jobs {
			active[job.ChunkID] = append(active[job.ChunkID], job)
		}
	}
	for _, chunkID := range rs.fsm.ListChunkIDs(fsm.ChunkStatusComplete) {
		if rs.stopping(ctx) {
			return false
		}
		rs.planChunk(chunkID, active[chunkID])
	}
	return true
}

// prune deletes done and abandoned jobs older than DoneRetention. It only
// proposes when there is something to delete.
func (rs *RepairScheduler) prune(now time.Time) {
	before := now.Add(-rs.cfg.DoneRetention)
	if !rs.hasPrunable(before) {
		return
	}
	if err := rs.propose(fsm.CmdPruneRepairJobs, fsm.CommandPruneRepairJobs{Before: before}); err != nil {
		rs.logger.Warn("failed to prune repair jobs", "err", err)
	}
}

func (rs *RepairScheduler) hasPrunable(before time.Time) bool {
	for _, status := range []fsm.RepairStatus{fsm.RepairStatusDone, fsm.RepairStatusLost} {
		jobs, _ := rs.fsm.GetJobsByStatus(status)
		for _, job := range jobs {
			if job.UpdatedAt.Before(before) {
				return true
			}
		}
	}
	return false
}

// Proposal helpers

// fail marks an active job failed; the FSM increments its attempts, and
// the retry waits retryDelay(attempts) from now.
func (rs *RepairScheduler) fail(job fsm.RepairJob, now time.Time, reason string) error {
	return rs.transition(job, now, fsm.CommandUpdateRepairJob{
		Status:        fsm.RepairStatusFailed,
		NextAttemptAt: now.Add(retryDelay(job.Attempts + 1)),
		Error:         reason,
	})
}

// requeue is fail for a job that was only delayed, not failed: it takes
// the same retry path without spending an attempt, so a long dispatch
// queue cannot exhaust its jobs' attempts.
func (rs *RepairScheduler) requeue(job fsm.RepairJob, now time.Time, reason string) error {
	return rs.transition(job, now, fsm.CommandUpdateRepairJob{
		Status:        fsm.RepairStatusFailed,
		NextAttemptAt: now.Add(retryDelay(job.Attempts)),
		Error:         reason,
		KeepAttempts:  true,
	})
}

// transition proposes upd for job, conditional on the job still being in
// the status it was read with.
func (rs *RepairScheduler) transition(job fsm.RepairJob, now time.Time, upd fsm.CommandUpdateRepairJob) error {
	upd.JobID = job.JobID
	upd.FromStatus = job.Status
	upd.UpdatedAt = now
	return rs.propose(fsm.CmdUpdateRepairJob, upd)
}

func (rs *RepairScheduler) createJob(chunkID, source, target string, now time.Time) error {
	return rs.propose(fsm.CmdCreateRepairJob, fsm.CommandCreateRepairJob{
		JobID:      uuid.NewString(),
		CreatedAt:  now,
		ChunkID:    chunkID,
		SourceNode: source,
		TargetNode: target,
	})
}

// proposeEvict removes nodeID from chunkID's replica list. A positive
// requireDurable makes the FSM refuse the eviction
// (fsm.ErrEvictUnderReplicates) unless that many durable replicas remain.
func (rs *RepairScheduler) proposeEvict(chunkID, nodeID, reason string, requireDurable int) error {
	return rs.propose(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{
		ChunkID:               chunkID,
		NodeID:                nodeID,
		EvictedAt:             rs.cfg.Now(),
		Reason:                reason,
		RequireDurableAtLeast: requireDurable,
	})
}

func (rs *RepairScheduler) markChunkLost(chunkID string) {
	rs.logger.Warn("chunk lost: no source replica remains", "chunkID", chunkID)
	if err := rs.propose(fsm.CmdMarkChunkLost, fsm.CommandMarkChunkLost{ChunkID: chunkID}); err != nil {
		rs.logger.Warn("failed to mark chunk lost", "chunkID", chunkID, "err", err)
	}
}

func (rs *RepairScheduler) propose(typ fsm.MetadataCmdType, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return rs.proposer.Propose(fsm.MetadataCommand{Type: typ, Payload: data})
}
