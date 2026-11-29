package scheduler

import (
	"slices"
	"time"

	"github.com/satyam709/distributed-fs/metadata/fsm"
)

// maxRetryDelay caps the exponential retry backoff.
const maxRetryDelay = 60 * time.Second

// retryDelay is the backoff before a job that has failed attempts times is
// retried: 2^attempts seconds, capped at maxRetryDelay.
func retryDelay(attempts uint64) time.Duration {
	if attempts >= 6 { // 2^6 s already exceeds the cap; also avoids overflow
		return maxRetryDelay
	}
	return min(time.Second<<attempts, maxRetryDelay)
}

// repairState is what planning needs to know about one chunk.
type repairState struct {
	chunk *fsm.ChunkRecord
	live  []fsm.NodeEntry // replicas on nodes that are not dead
}

// loadRepairState reads chunkID and its live replicas. ok is false when the
// chunk is unknown or not complete: only complete chunks are repaired (an
// allocated chunk has no replicas yet by design).
func (rs *RepairScheduler) loadRepairState(chunkID string) (st repairState, ok bool) {
	chunk, err := rs.fsm.GetChunk(chunkID)
	if err != nil || chunk.Status != fsm.ChunkStatusComplete {
		return repairState{}, false
	}
	live, err := rs.fsm.GetChunkLocations(chunkID)
	if err != nil {
		return repairState{}, false
	}
	return repairState{chunk: chunk, live: live}, true
}

// deficit is how many more replicas the chunk needs once the given active
// jobs complete.
func (rs *RepairScheduler) deficit(st repairState, active []fsm.RepairJob) int {
	return rs.cfg.ReplicationFactor - len(st.live) - len(active)
}

// planChunk creates jobs covering chunkID's replica deficit, given its
// active (pending or in-progress) jobs. A chunk with no live replica cannot
// be repaired; once no active job remains for it either, it is marked lost.
// planMu must be held.
func (rs *RepairScheduler) planChunk(chunkID string, active []fsm.RepairJob) {
	st, ok := rs.loadRepairState(chunkID)
	if !ok {
		return
	}
	if len(st.live) == 0 {
		if len(active) == 0 {
			rs.markChunkLost(chunkID)
		}
		return
	}
	need := rs.deficit(st, active)
	if need <= 0 {
		return
	}

	source := rs.sourceStrategy.SelectPrimary(st.live).NodeID
	now := rs.cfg.Now()
	for _, target := range rs.selectTargets(st, active, need) {
		if err := rs.createJob(chunkID, source, target.NodeID, now); err != nil {
			rs.logger.Warn("failed to create repair job", "chunkID", chunkID, "target", target.NodeID, "err", err)
		}
	}
}

// stallReason says why an active job can no longer make progress, or
// returns "" if it still can:
//   - a pending job not dispatched within JobTimeout (its source stopped
//     heartbeating);
//   - an in-progress job with no report within JobTimeout of dispatch;
//   - a job whose source no longer holds a live replica of the chunk.
func (rs *RepairScheduler) stallReason(job fsm.RepairJob, now time.Time) string {
	switch {
	case job.Status == fsm.RepairStatusPending && now.Sub(job.UpdatedAt) > rs.cfg.JobTimeout:
		return "not dispatched in time"
	case job.Status == fsm.RepairStatusInProgress && now.Sub(job.DispatchedAt) > rs.cfg.JobTimeout:
		return "timed out"
	case !rs.sourceIsLive(job):
		return "source replica unavailable"
	}
	return ""
}

// sourceIsLive reports whether the job's source still holds a live replica.
func (rs *RepairScheduler) sourceIsLive(job fsm.RepairJob) bool {
	live, err := rs.fsm.GetChunkLocations(job.ChunkID)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(live, func(n fsm.NodeEntry) bool { return n.NodeID == job.SourceNodeID })
}

// retry re-plans a failed job whose backoff has elapsed: it goes back to
// pending with a freshly chosen source and target, or is closed when the
// chunk no longer needs it. planMu must be held.
func (rs *RepairScheduler) retry(job fsm.RepairJob, now time.Time) {
	st, ok := rs.loadRepairState(job.ChunkID)
	if !ok {
		rs.abandon(job, now, "chunk is no longer repairable")
		return
	}
	if len(st.live) == 0 {
		rs.abandon(job, now, "no live replica to copy from")
		return
	}
	others := rs.fsm.ActiveRepairJobs(job.ChunkID) // excludes job: it is failed
	if rs.deficit(st, others) <= 0 {
		// Other repairs already restore the replication factor.
		rs.logTransitionErr(job, rs.transition(job, now, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusDone}))
		return
	}

	targets := rs.selectTargets(st, others, 1)
	if len(targets) == 0 {
		// No eligible target right now: wait another backoff period
		// without spending an attempt.
		rs.logTransitionErr(job, rs.transition(job, now, fsm.CommandUpdateRepairJob{
			Status:        fsm.RepairStatusFailed,
			NextAttemptAt: now.Add(retryDelay(job.Attempts)),
			Error:         "no eligible repair target",
		}))
		return
	}
	rs.logTransitionErr(job, rs.transition(job, now, fsm.CommandUpdateRepairJob{
		Status:     fsm.RepairStatusPending,
		SourceNode: rs.sourceStrategy.SelectPrimary(st.live).NodeID,
		TargetNode: targets[0].NodeID,
	}))
}

// abandon gives up on a job. If that leaves the chunk with neither a live
// replica nor an active job, the chunk is marked lost.
func (rs *RepairScheduler) abandon(job fsm.RepairJob, now time.Time, reason string) {
	rs.logger.Warn("abandoning repair job", "jobID", job.JobID, "chunkID", job.ChunkID,
		"attempts", job.Attempts, "reason", reason)
	err := rs.transition(job, now, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusLost, Error: reason})
	if err != nil {
		rs.logTransitionErr(job, err)
		return
	}
	st, ok := rs.loadRepairState(job.ChunkID)
	if ok && len(st.live) == 0 && rs.fsm.ActiveRepairCount(job.ChunkID) == 0 {
		rs.markChunkLost(job.ChunkID)
	}
}

// selectTargets picks up to count alive nodes to copy the chunk to,
// skipping its live replicas and the targets of its active jobs. When
// fewer eligible nodes exist it returns as many as it can.
func (rs *RepairScheduler) selectTargets(st repairState, active []fsm.RepairJob, count int) []fsm.NodeEntry {
	candidates, err := rs.fsm.GetLiveNodes()
	if err != nil {
		rs.logger.Error("cannot list live nodes", err)
		return nil
	}
	exclude := slices.Clone(st.live)
	for _, job := range active {
		exclude = append(exclude, fsm.NodeEntry{NodeID: job.TargetNodeID})
	}
	targets, err := rs.targetStrategy.SelectNodes(candidates, st.chunk.ChunkID, int(st.chunk.Size), count, exclude...)
	if err != nil {
		rs.logger.Warn("not enough repair targets", "chunkID", st.chunk.ChunkID,
			"wanted", count, "found", len(targets), "err", err)
	}
	return targets
}

func (rs *RepairScheduler) logTransitionErr(job fsm.RepairJob, err error) {
	if err = ignoreConflict(err); err != nil {
		rs.logger.Warn("failed to update repair job", "jobID", job.JobID, "chunkID", job.ChunkID, "err", err)
	}
}
