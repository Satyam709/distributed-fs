// Package scheduler implements the RepairScheduler, which runs on the Raft
// leader and keeps every complete chunk at its replication factor.
//
// All repair state lives in the replicated FSM as RepairJobs, so a new
// leader simply carries on from where the old one stopped. A job moves
//
//	pending → in-progress → done
//	              ↓
//	           failed → pending (retry after backoff) … → abandoned
//
// Jobs are dispatched to their source node on its heartbeat
// (DispatchForNode); the source copies the chunk to the target and reports
// the outcome (OnJobComplete). A periodic Tick times out silent jobs,
// retries or abandons failed ones, rescans for under-replicated chunks the
// event-driven paths missed, and prunes old finished jobs.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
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
	// JobTimeout is how long a dispatched job may run without a report
	// before it is considered failed.
	JobTimeout time.Duration
	// RescanInterval is how often a full scan for under-replicated chunks
	// and the pruning of finished jobs run.
	RescanInterval time.Duration
	// DoneRetention is how long done and abandoned jobs are kept.
	DoneRetention time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
}

// RepairScheduler schedules, dispatches and tracks chunk repair jobs. It
// holds no repair state of its own beyond housekeeping timestamps; every
// job lives in the FSM. It is safe for concurrent use.
type RepairScheduler struct {
	proposer       Proposer
	fsm            *fsm.MetadataFSM
	sourceStrategy placement.PlacementStrategy // picks the live replica to copy from
	targetStrategy placement.PlacementStrategy // picks the nodes to copy to
	cfg            SchedulerConfig
	logger         *logging.CLogger

	// planMu serialises planning (Tick and the ScheduleRepair entry points)
	// so two callers cannot both see the same deficit and over-schedule a
	// chunk. Dispatch and result handling need no lock: they rely on the
	// FSM's conditional job updates instead.
	planMu     sync.Mutex
	lastRescan time.Time // guarded by planMu; zero forces a rescan

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewRepairScheduler constructs a RepairScheduler. src picks repair sources
// among a chunk's live replicas and dst picks repair targets among alive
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
				rs.Tick()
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

// Tick runs one scheduling round on the leader: time out silent jobs,
// retry or abandon failed ones, then, when due, rescan every chunk and
// prune old finished jobs. It is exported for tests.
func (rs *RepairScheduler) Tick() {
	rs.planMu.Lock()
	defer rs.planMu.Unlock()

	if !rs.proposer.IsLeader() {
		// Rescan promptly once leadership is (re)gained.
		rs.lastRescan = time.Time{}
		return
	}

	now := rs.cfg.Now()
	rs.expireTimedOut(now)
	rs.retryOrAbandonFailed(now)
	if rs.lastRescan.IsZero() || now.Sub(rs.lastRescan) >= rs.cfg.RescanInterval {
		rs.rescan()
		rs.prune(now)
		rs.lastRescan = now
	}
}

// TriggerRepair is called when a node is marked dead or starts draining. It
// evicts the node from every chunk it holds and re-replicates those chunks.
func (rs *RepairScheduler) TriggerRepair(nodeID string) {
	chunkIDs, err := rs.fsm.GetChunksByNode(nodeID)
	if err != nil {
		rs.logger.Error("cannot list chunks of node", err, "nodeID", nodeID)
		return
	}
	for _, chunkID := range chunkIDs {
		if err := rs.proposeEvict(chunkID, nodeID, "node left the cluster"); err != nil {
			rs.logger.Warn("failed to evict node from chunk", "chunkID", chunkID, "nodeID", nodeID, "err", err)
		}
		rs.ScheduleRepairForChunk(chunkID)
	}
}

// ScheduleRepairForChunk creates repair jobs for chunkID if it is complete
// and under-replicated, counting its active jobs toward the replication
// factor. A complete chunk with no live replica and no active job is
// marked lost.
func (rs *RepairScheduler) ScheduleRepairForChunk(chunkID string) {
	rs.planMu.Lock()
	defer rs.planMu.Unlock()
	rs.planChunk(chunkID, rs.fsm.ActiveRepairJobs(chunkID))
}

// DispatchForNode hands up to maxDispatchPerHeartbeat of the node's pending
// jobs to it: each is marked in-progress and returned so the heartbeat
// response can carry it. A job is returned only if this call moved it, so
// concurrent heartbeats never dispatch a job twice.
func (rs *RepairScheduler) DispatchForNode(nodeID string) []fsm.RepairJob {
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
		upd := fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusInProgress, DispatchedAt: now}
		if err := rs.transition(job, now, upd); err != nil {
			rs.logger.Warn("failed to dispatch repair job", "jobID", job.JobID, "err", err)
			continue
		}
		job.Status, job.DispatchedAt, job.UpdatedAt = fsm.RepairStatusInProgress, now, now
		dispatched = append(dispatched, job)
	}
	return dispatched
}

// OnJobComplete records a storage node's report for jobID. Success marks
// the job done and registers the target as a replica; failure marks it
// failed with a retry backoff. Reports that no longer match the job's state
// (duplicates, or late reports for a job that has moved on) are ignored.
// It returns fsm.ErrJobNotFound for an unknown job.
func (rs *RepairScheduler) OnJobComplete(jobID string, success bool, errMsg string) error {
	job, err := rs.fsm.GetRepairJob(jobID)
	if err != nil {
		return err
	}
	now := rs.cfg.Now()

	// A success is still credible for a job that timed out: it keeps its
	// target until a retry re-plans it.
	accepted := job.Status == fsm.RepairStatusInProgress ||
		(success && job.Status == fsm.RepairStatusFailed)
	if !accepted {
		rs.logger.Info("ignoring stale repair report", "jobID", jobID, "status", job.Status, "success", success)
		return nil
	}

	if !success {
		err := rs.fail(job, now, errMsg)
		return ignoreConflict(err)
	}
	if err := rs.transition(job, now, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusDone}); err != nil {
		return ignoreConflict(err)
	}
	return rs.propose(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: job.ChunkID, NodeID: job.TargetNodeID})
}

// ignoreConflict drops ErrRepairJobConflict: the job changed state between
// our read and the proposal, so the decision is stale and safely skipped.
func ignoreConflict(err error) error {
	if errors.Is(err, fsm.ErrRepairJobConflict) {
		return nil
	}
	return err
}

// expireTimedOut fails in-progress jobs dispatched longer than JobTimeout ago.
func (rs *RepairScheduler) expireTimedOut(now time.Time) {
	jobs, _ := rs.fsm.GetJobsByStatus(fsm.RepairStatusInProgress)
	for _, job := range jobs {
		if now.Sub(job.DispatchedAt) <= rs.cfg.JobTimeout {
			continue
		}
		rs.logger.Warn("repair job timed out", "jobID", job.JobID, "chunkID", job.ChunkID, "dispatchedAt", job.DispatchedAt)
		if err := ignoreConflict(rs.fail(job, now, "timed out")); err != nil {
			rs.logger.Warn("failed to time out repair job", "jobID", job.JobID, "err", err)
		}
	}
}

// retryOrAbandonFailed abandons failed jobs that ran out of attempts and
// re-plans those whose backoff has elapsed.
func (rs *RepairScheduler) retryOrAbandonFailed(now time.Time) {
	jobs, _ := rs.fsm.GetJobsByStatus(fsm.RepairStatusFailed)
	for _, job := range jobs {
		switch {
		case job.Attempts >= uint64(rs.cfg.MaxAttempts):
			rs.abandon(job, now, job.Error)
		case !now.Before(job.NextAttemptAt):
			rs.retry(job, now)
		}
	}
}

// rescan plans every complete chunk, catching under-replication that no
// event reported (or that a previous leader never finished handling).
func (rs *RepairScheduler) rescan() {
	active := make(map[string][]fsm.RepairJob)
	for _, status := range []fsm.RepairStatus{fsm.RepairStatusPending, fsm.RepairStatusInProgress} {
		jobs, _ := rs.fsm.GetJobsByStatus(status)
		for _, job := range jobs {
			active[job.ChunkID] = append(active[job.ChunkID], job)
		}
	}
	for _, chunkID := range rs.fsm.ListChunkIDs(fsm.ChunkStatusComplete) {
		rs.planChunk(chunkID, active[chunkID])
	}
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

// fail marks an in-progress job failed; the FSM increments its attempts,
// and the retry waits retryDelay(attempts) from now.
func (rs *RepairScheduler) fail(job fsm.RepairJob, now time.Time, reason string) error {
	return rs.transition(job, now, fsm.CommandUpdateRepairJob{
		Status:        fsm.RepairStatusFailed,
		NextAttemptAt: now.Add(retryDelay(job.Attempts + 1)),
		Error:         reason,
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

func (rs *RepairScheduler) proposeEvict(chunkID, nodeID, reason string) error {
	return rs.propose(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{
		ChunkID:   chunkID,
		NodeID:    nodeID,
		EvictedAt: rs.cfg.Now(),
		Reason:    reason,
	})
}

func (rs *RepairScheduler) markChunkLost(chunkID string) {
	rs.logger.Error("chunk lost: no live replica remains", nil, "chunkID", chunkID)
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
