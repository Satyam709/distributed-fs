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

// verdict is what the rules say to do with a copy a node reports holding.
type verdict int

const (
	keepCopy    verdict = iota // leave it as it is
	deleteCopy                 // the node should delete it
	listCopy                   // list it as a replica of the chunk
	recoverCopy                // list it and return the lost chunk to complete
)

// judge applies the rules for a copy of chunkID that node reports holding,
// without changing anything. When a read fails the copy is kept; a later
// report judges it again.
//
//   - Unknown (an orphan, e.g. of a purged file) or deleting: delete.
//   - Allocated: keep; an upload is in flight and its commit lists the node.
//   - Lost: recover, if node is a valid repair source.
//   - Complete and listed on node, or without a checksum: keep.
//   - Complete and not listed: delete only a surplus copy, one whose
//     chunk's alive replicas alone meet the replication factor (suspect
//     ones may yet die). List it when node is alive and the chunk is below
//     its replication factor, e.g. after a revived node's replicas were
//     evicted. Otherwise keep it unlisted, e.g. on a draining node.
func (r *Reconciler) judge(node fsm.NodeEntry, chunkID string) verdict {
	chunk, err := r.fsm.GetChunk(chunkID)
	if errors.Is(err, fsm.ErrChunkNotFound) {
		return deleteCopy
	}
	if err != nil {
		r.logger.Warn("cannot read reported chunk", "chunkID", chunkID, "err", err)
		return keepCopy
	}
	switch chunk.Status {
	case fsm.ChunkStatusDeleting:
		return deleteCopy
	case fsm.ChunkStatusLost:
		if node.Status.IsSource() {
			return recoverCopy
		}
		return keepCopy
	case fsm.ChunkStatusComplete:
		if len(chunk.Checksum) == 0 {
			return keepCopy
		}
		// The listing and the counts come from one consistent read, so a
		// copy listed meanwhile is never counted toward its own surplus.
		view, err := r.fsm.ReplicaView(chunkID)
		switch {
		case err != nil, slices.Contains(view.Replicas, node.NodeID):
			return keepCopy
		case view.Alive >= r.rf:
			return deleteCopy
		case node.Status == fsm.NodeStatusAlive && view.Durable < r.rf:
			return listCopy
		default:
			return keepCopy
		}
	default:
		return keepCopy
	}
}

// shouldDelete judges node's copy of chunkID, carries out the verdict, and
// reports whether the node should delete the copy.
func (r *Reconciler) shouldDelete(node fsm.NodeEntry, chunkID string) bool {
	switch r.judge(node, chunkID) {
	case deleteCopy:
		return true
	case listCopy:
		r.adoptCopy(node.NodeID, chunkID)
	case recoverCopy:
		r.recoverLost(node.NodeID, chunkID)
	}
	return false
}

// Unwanted returns the chunks of ids that nodeID should still delete under
// the current state: a delete decided earlier is only sent if the rules
// still call for it, so a copy that has become needed since is kept. None
// is returned for an unknown node.
func (r *Reconciler) Unwanted(nodeID string, ids []string) []string {
	node, ok := r.node(nodeID)
	if !ok {
		return nil
	}
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool {
		return r.judge(node, id) != deleteCopy
	})
}

// adoptCopy lists nodeID's copy as a replica of the complete chunkID.
func (r *Reconciler) adoptCopy(nodeID, chunkID string) {
	if err := r.propose(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: chunkID, NodeID: nodeID}); err != nil {
		r.logger.Warn("cannot restore reported replica", "chunkID", chunkID, "nodeID", nodeID, "err", err)
		return
	}
	r.logger.Info("restored reported replica", "chunkID", chunkID, "nodeID", nodeID)
}

// recoverLost lists nodeID's copy of a lost chunk, returns the chunk to
// complete and queues its re-replication.
func (r *Reconciler) recoverLost(nodeID, chunkID string) {
	err := r.propose(fsm.CmdMarkChunkRecovered, fsm.CommandMarkChunkRecovered{ChunkID: chunkID, NodeID: nodeID})
	if err != nil {
		r.logger.Warn("cannot recover lost chunk", "chunkID", chunkID, "nodeID", nodeID, "err", err)
		return
	}
	r.logger.Info("recovered lost chunk", "chunkID", chunkID, "nodeID", nodeID)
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
