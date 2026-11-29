// Package reconcile applies storage-node block reports to the metadata FSM.
//
// A storage node reports the chunks it holds: incrementally on its
// heartbeats (chunks stored and removed since the last report) and in full
// on registration, periodically, and when the leader asks for it. The
// Reconciler compares each report with the FSM's replica lists, proposes
// the corrections, and returns the chunks the node should delete; the
// caller sends those back on the heartbeat response.
package reconcile

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/watcher"
)

// Scheduler queues repairs for chunks a report shows to be
// under-replicated. RequestRepair must not block: the reconciler runs
// inside the heartbeat and register RPC handlers.
type Scheduler interface {
	RequestRepair(chunkID string)
}

// Reconciler applies block reports. It keeps no state of its own and is
// safe for concurrent use; it should only be called on the leader.
type Reconciler struct {
	fsm       *fsm.MetadataFSM
	proposer  watcher.Proposer
	scheduler Scheduler
	rf        int
	logger    *logging.CLogger
}

// NewReconciler returns a Reconciler that reads f, proposes corrections
// through p, queues repairs on s, and keeps chunks at replication factor rf.
func NewReconciler(f *fsm.MetadataFSM, p watcher.Proposer, s Scheduler, rf int) *Reconciler {
	return &Reconciler{
		fsm:       f,
		proposer:  p,
		scheduler: s,
		rf:        rf,
		logger:    logging.NewCLogger().With("component", "Reconciler"),
	}
}

// ApplyIncremental applies an incremental block report: nodeID stored the
// added chunks and removed the removed ones since its last report. A chunk
// in both lists counts as removed. It returns the sorted IDs of the chunks
// the node should delete.
func (r *Reconciler) ApplyIncremental(nodeID string, added, removed []string) (deletes []string) {
	node, ok := r.node(nodeID)
	if !ok {
		return nil
	}
	removed = sortedUnique(removed)
	for _, id := range removed {
		chunk, err := r.fsm.GetChunk(id)
		if err != nil || !slices.Contains(chunk.Replicas, nodeID) {
			continue
		}
		r.evictMissing(nodeID, chunk, "node reported the chunk removed")
	}
	for _, id := range sortedUnique(added) {
		if _, gone := slices.BinarySearch(removed, id); gone {
			continue
		}
		if r.shouldDelete(node, id) {
			deletes = append(deletes, id)
		}
	}
	return deletes
}

// ApplyFull applies a full block report: all lists every chunk nodeID held
// at reportTime. Each reported chunk is handled as an added one. Each chunk
// the FSM lists on the node but the report lacks is evicted, provided it was
// committed before reportTime: one committed later may have been stored
// after the report was taken. It returns the sorted IDs of the chunks the
// node should delete.
func (r *Reconciler) ApplyFull(nodeID string, all []string, reportTime time.Time) (deletes []string) {
	node, ok := r.node(nodeID)
	if !ok {
		return nil
	}
	reported := sortedUnique(all)
	listed, err := r.fsm.GetChunksByNode(nodeID)
	if err != nil {
		r.logger.Error("cannot list the node's chunks", err, "nodeID", nodeID)
	}
	for _, id := range listed {
		if _, found := slices.BinarySearch(reported, id); found {
			continue
		}
		chunk, err := r.fsm.GetChunk(id)
		if err != nil || !chunk.CommittedAt.Before(reportTime) {
			continue
		}
		r.evictMissing(nodeID, chunk, "chunk missing from full block report")
	}
	for _, id := range reported {
		if r.shouldDelete(node, id) {
			deletes = append(deletes, id)
		}
	}
	return deletes
}

// shouldDelete applies the rules for a chunk node reports holding and
// reports whether the node should delete its copy. When a read or a
// proposal fails the copy is kept; a later report retries.
func (r *Reconciler) shouldDelete(node fsm.NodeEntry, chunkID string) bool {
	chunk, err := r.fsm.GetChunk(chunkID)
	if errors.Is(err, fsm.ErrChunkNotFound) {
		return true // an orphan, e.g. of a purged file
	}
	if err != nil {
		r.logger.Warn("cannot read reported chunk", "chunkID", chunkID, "err", err)
		return false
	}
	switch chunk.Status {
	case fsm.ChunkStatusDeleting:
		return true
	case fsm.ChunkStatusLost:
		r.recoverLost(node, chunkID)
		return false
	case fsm.ChunkStatusComplete:
		if slices.Contains(chunk.Replicas, node.NodeID) || len(chunk.Checksum) == 0 {
			return false
		}
		return r.unlistedCopy(node, chunkID)
	default:
		// Allocated: an upload is in flight and its commit lists the node.
		return false
	}
}

// unlistedCopy handles node's copy of a complete chunk the FSM does not list
// on it, and reports whether the node should delete it. Only a surplus copy
// is deleted: the chunk's alive replicas alone meet the replication factor
// (suspect ones may yet die). The copy is listed again when node is alive
// and the chunk is below its replication factor, e.g. after a revived
// node's replicas were evicted. Otherwise it is kept unlisted, e.g. on a
// draining node, and the node's next report judges it again.
func (r *Reconciler) unlistedCopy(node fsm.NodeEntry, chunkID string) (deleteCopy bool) {
	view, err := r.fsm.ReplicaView(chunkID)
	if err != nil {
		return false
	}
	if view.Alive >= r.rf {
		return true
	}
	if node.Status != fsm.NodeStatusAlive || view.Durable >= r.rf {
		return false
	}
	if err := r.propose(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: chunkID, NodeID: node.NodeID}); err != nil {
		r.logger.Warn("cannot restore reported replica", "chunkID", chunkID, "nodeID", node.NodeID, "err", err)
		return false
	}
	r.logger.Info("restored reported replica", "chunkID", chunkID, "nodeID", node.NodeID)
	return false
}

// recoverLost lists node's copy of a lost chunk, returns the chunk to
// complete and queues its re-replication. The node must be a valid repair
// source (alive, suspect or draining).
func (r *Reconciler) recoverLost(node fsm.NodeEntry, chunkID string) {
	if !node.Status.IsSource() {
		return
	}
	err := r.propose(fsm.CmdMarkChunkRecovered, fsm.CommandMarkChunkRecovered{ChunkID: chunkID, NodeID: node.NodeID})
	if err != nil {
		r.logger.Warn("cannot recover lost chunk", "chunkID", chunkID, "nodeID", node.NodeID, "err", err)
		return
	}
	r.logger.Info("recovered lost chunk", "chunkID", chunkID, "nodeID", node.NodeID)
	r.scheduler.RequestRepair(chunkID)
}

// evictMissing removes nodeID from the replicas of a chunk it no longer
// holds and queues the repair of a complete chunk. Evicting the last holder
// of a deleting chunk purges it.
func (r *Reconciler) evictMissing(nodeID string, chunk *fsm.ChunkRecord, reason string) {
	err := r.propose(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{
		ChunkID:   chunk.ChunkID,
		NodeID:    nodeID,
		EvictedAt: time.Now(),
		Reason:    reason,
	})
	if err != nil {
		r.logger.Warn("cannot evict missing replica", "chunkID", chunk.ChunkID, "nodeID", nodeID, "err", err)
		return
	}
	r.logger.Info("evicted missing replica", "chunkID", chunk.ChunkID, "nodeID", nodeID, "reason", reason)
	if chunk.Status == fsm.ChunkStatusComplete {
		r.scheduler.RequestRepair(chunk.ChunkID)
	}
}

// node returns the reporting node's entry; reports from an unknown node are
// ignored.
func (r *Reconciler) node(nodeID string) (fsm.NodeEntry, bool) {
	node, err := r.fsm.GetNode(nodeID)
	if err != nil {
		r.logger.Warn("ignoring block report from unknown node", "nodeID", nodeID, "err", err)
		return fsm.NodeEntry{}, false
	}
	return *node, true
}

func (r *Reconciler) propose(typ fsm.MetadataCmdType, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return r.proposer.Propose(fsm.MetadataCommand{Type: typ, Payload: data})
}

// sortedUnique returns a sorted copy of ids without duplicates.
func sortedUnique(ids []string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return slices.Compact(out)
}
