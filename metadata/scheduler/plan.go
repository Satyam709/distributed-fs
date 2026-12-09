package scheduler

import (
	"errors"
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
	chunk    *fsm.ChunkRecord
	replicas fsm.ReplicaView
}

// loadRepairState reads chunkID and its classified replicas. ok is false
// when the chunk is unknown or not complete: only complete chunks are
// repaired (an allocated chunk has no replicas yet by design, and a
// deleting one is no longer wanted).
func (rs *RepairScheduler) loadRepairState(chunkID string) (st repairState, ok bool) {
	chunk, err := rs.fsm.GetChunk(chunkID)
	if err != nil || chunk.Status != fsm.ChunkStatusComplete {
		return repairState{}, false
	}
	replicas, err := rs.fsm.ReplicaView(chunkID)
	if err != nil {
		return repairState{}, false
	}
	return repairState{chunk: chunk, replicas: replicas}, true
}

// chunkDeleted reports whether chunkID belongs to a deleted file: the chunk
// is deleting or already purged. Its repair jobs have no deficit to cover.
func (rs *RepairScheduler) chunkDeleted(chunkID string) bool {
	chunk, err := rs.fsm.GetChunk(chunkID) // the only error is ErrChunkNotFound
	return err != nil || chunk.Status == fsm.ChunkStatusDeleting
}

// deficit is how many more durable replicas the chunk needs once the given
// active jobs complete.
func (rs *RepairScheduler) deficit(st repairState, active []fsm.RepairJob) int {
	return rs.cfg.ReplicationFactor - st.replicas.Durable - len(active)
}

// planChunk creates jobs covering chunkID's replica deficit, given its
// active (pending or in-progress) jobs, and evicts draining replicas the
// chunk no longer needs. A chunk with no source replica cannot be
// repaired; once no active job remains for it either, it is marked lost.
// planMu must be held.
func (rs *RepairScheduler) planChunk(chunkID string, active []fsm.RepairJob) {
	st, ok := rs.loadRepairState(chunkID)
	if !ok {
		return
	}
	if len(st.replicas.Sources) == 0 {
		if len(active) == 0 {
			rs.markChunkLost(chunkID)
		}
		return
	}
	rs.evictDrained(st)
	need := rs.deficit(st, active)
	if need <= 0 {
		return
	}

	source := rs.selectSource(st)
	now := rs.cfg.Now()
	for _, target := range rs.selectTargets(st, active, need) {
		if err := rs.createJob(chunkID, source, target.NodeID, now); err != nil {
			rs.logger.Warn("failed to create repair job", "chunkID", chunkID, "target", target.NodeID, "err", err)
		}
	}
}

// evictDrained removes the chunk's draining replicas from its replica list
// once its durable replicas alone meet the replication factor: only then
// is the draining copy no longer needed. The FSM re-checks that condition
// when it applies the eviction, so a node lost since st was read cannot
// leave the chunk short. The node's on-disk copy is cleaned up later by
// reconciliation.
func (rs *RepairScheduler) evictDrained(st repairState) {
	if st.replicas.Durable < rs.cfg.ReplicationFactor {
		return
	}
	for _, node := range st.replicas.Draining() {
		err := rs.proposeEvict(st.chunk.ChunkID, node.NodeID, "drained: replication factor restored", rs.cfg.ReplicationFactor)
		switch {
		case errors.Is(err, fsm.ErrEvictUnderReplicates):
			rs.logger.Debug("keeping drained replica: the chunk is short without it",
				"chunkID", st.chunk.ChunkID, "nodeID", node.NodeID)
		case err != nil:
			rs.logger.Warn("failed to evict drained replica", "chunkID", st.chunk.ChunkID, "nodeID", node.NodeID, "err", err)
		}
	}
}

// stallReason says why an active job can no longer make progress, or
// returns "" if it still can. delayed reports that the job merely waited
// too long, which is not a failure and costs it no attempt.
//   - its source no longer holds a source replica of the chunk;
//   - an in-progress job got no report within JobTimeout of dispatch;
//   - a pending job was not dispatched within JobTimeout (delayed: a long
//     dispatch queue at its source).
func (rs *RepairScheduler) stallReason(job fsm.RepairJob, now time.Time) (reason string, delayed bool) {
	switch {
	case !rs.isSource(job.ChunkID, job.SourceNodeID):
		return "source replica unavailable", false
	case job.Status == fsm.RepairStatusInProgress && now.Sub(job.DispatchedAt) > rs.cfg.JobTimeout:
		return "timed out", false
	case job.Status == fsm.RepairStatusPending && now.Sub(job.UpdatedAt) > rs.cfg.JobTimeout:
		return "not dispatched in time", true
	}
	return "", false
}

// isSource reports whether nodeID still holds a source replica of chunkID.
// A draining node does, so its in-flight jobs carry on.
func (rs *RepairScheduler) isSource(chunkID, nodeID string) bool {
	replicas, err := rs.fsm.ReplicaView(chunkID)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(replicas.Sources, func(n fsm.NodeEntry) bool { return n.NodeID == nodeID })
}

// retry re-plans a failed job whose backoff has elapsed: it goes back to
// pending with a freshly chosen source and target, or is closed when the
// chunk no longer needs it. planMu must be held.
func (rs *RepairScheduler) retry(job fsm.RepairJob, now time.Time) {
	st, ok := rs.loadRepairState(job.ChunkID)
	if !ok {
		if rs.chunkDeleted(job.ChunkID) {
			rs.closeDeleted(job, now)
		} else {
			rs.abandon(job, now, "chunk is no longer repairable")
		}
		return
	}
	if len(st.replicas.Sources) == 0 {
		rs.abandon(job, now, "no replica left to copy from")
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
		SourceNode: rs.selectSource(st),
		TargetNode: targets[0].NodeID,
	}))
}

// closeDeleted marks done a job whose chunk's file was deleted (see
// chunkDeleted). A failure is only logged: a later tick closes the job.
func (rs *RepairScheduler) closeDeleted(job fsm.RepairJob, now time.Time) {
	rs.logger.Info("closing repair job: the chunk's file was deleted", "jobID", job.JobID, "chunkID", job.ChunkID)
	rs.logTransitionErr(job, rs.transition(job, now, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusDone}))
}

// abandon gives up on a job. If that leaves the chunk with neither a
// source replica nor an active job, the chunk is marked lost.
func (rs *RepairScheduler) abandon(job fsm.RepairJob, now time.Time, reason string) {
	rs.logger.Warn("abandoning repair job", "jobID", job.JobID, "chunkID", job.ChunkID,
		"attempts", job.Attempts, "reason", reason)
	err := rs.transition(job, now, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusLost, Error: reason})
	if err != nil {
		rs.logTransitionErr(job, err)
		return
	}
	st, ok := rs.loadRepairState(job.ChunkID)
	if ok && len(st.replicas.Sources) == 0 && rs.fsm.ActiveRepairCount(job.ChunkID) == 0 {
		rs.markChunkLost(job.ChunkID)
	}
}

// selectSource picks the replica to copy the chunk from. Serving replicas
// are preferred: a draining node may leave at any moment, so it is used
// only when it holds the last copies. st must have a source replica.
func (rs *RepairScheduler) selectSource(st repairState) string {
	candidates := st.replicas.Serving
	if len(candidates) == 0 {
		candidates = st.replicas.Sources
	}
	return rs.sourceStrategy.SelectPrimary(candidates).NodeID
}

// selectTargets picks up to count alive nodes to copy the chunk to,
// skipping nodes that already hold it and the targets of its active jobs.
// When fewer eligible nodes exist it returns as many as it can.
func (rs *RepairScheduler) selectTargets(st repairState, active []fsm.RepairJob, count int) []fsm.NodeEntry {
	candidates, err := rs.fsm.GetLiveNodes()
	if err != nil {
		rs.logger.Error("cannot list live nodes", err)
		return nil
	}
	exclude := slices.Clone(st.replicas.Sources)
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
