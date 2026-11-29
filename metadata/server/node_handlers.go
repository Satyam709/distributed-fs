package server

import (
	"context"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type nodeLookup interface {
	GetNode(nodeID string) (*fsm.NodeEntry, error)
}

func (h *MetadataServiceHandler) RegisterNode(ctx context.Context, req *pb.RegisterNodeRequest) (*pb.RegisterNodeResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}
	receivedAt := time.Now()

	cmd, err := newCommand(fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID:     req.NodeId,
		Address:    req.Address,
		FreeSpace:  uint64(req.FreeSpace),
		ChunkCount: uint64(len(req.ChunkIds)),
		CreatedAt:  receivedAt,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error creating register command: %v", err)
	}

	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		return nil, status.Errorf(codes.Internal, "error proposing register command: %v", err)
	}

	// Registration counts as a heartbeat for liveness purposes.
	h.deps.Watcher.Observe(req.NodeId)

	// The registration's chunk list is a full block report. Its deletes go
	// out on the node's next heartbeat.
	deletes := h.deps.Reconciler.ApplyFull(req.NodeId, req.ChunkIds, reportTime(req.ReportTimeUnixMs, receivedAt))
	h.setPendingDeletes(req.NodeId, deletes)

	return &pb.RegisterNodeResponse{NodeId: req.NodeId}, nil
}

func (h *MetadataServiceHandler) DeregisterNode(ctx context.Context, req *pb.DeregisterNodeRequest) (*pb.DeregisterNodeResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}

	_, err := h.deps.FSM.GetNode(req.NodeId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "node not found: %s", req.NodeId)
	}

	cmd, err := newCommand(fsm.CmdDeregisterNode, fsm.CommandDeregisterNode{
		NodeID:    req.NodeId,
		UpdatedAt: time.Now(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error creating deregister command: %v", err)
	}

	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		return nil, status.Errorf(codes.Internal, "error proposing deregister command: %v", err)
	}

	// Queue re-replication of the node's chunks; the scheduler copies them
	// off the draining node before evicting it. Queuing keeps this RPC from
	// waiting behind a running scheduler tick.
	h.deps.Scheduler.RequestNodeRepair(req.NodeId)

	return &pb.DeregisterNodeResponse{Success: true}, nil
}

func (h *MetadataServiceHandler) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}
	receivedAt := time.Now()
	// -1 see if the node even exists if not signal it to register first
	node, err := h.deps.FSM.GetNode(req.NodeId)
	if err != nil {
		if err == fsm.ErrNodeNotFound {
			return nil, status.Error(codes.NotFound, "node not registered")
		}
		return nil, status.Error(codes.Internal, "internal")
	}
	// 0. Count the heartbeat
	h.mu.Lock()
	h.heartbeatsCount[req.NodeId]++
	count := h.heartbeatsCount[req.NodeId]
	h.mu.Unlock()
	// 1. NodeWatcher.Observe(nodeID) — leader-local, in memory, not Raft
	h.deps.Watcher.Observe(req.NodeId)
	// 1b. A heartbeat from a suspect or dead node revives it. A dead node's
	// replicas were evicted, so it is asked for a full block report to
	// restore them.
	requestFull := false
	if node.Status == fsm.NodeStatusSuspect || node.Status == fsm.NodeStatusDead {
		requestFull = h.reviveNode(req.NodeId) && node.Status == fsm.NodeStatusDead
	}
	// 1c. Apply the block report, after the revival so the node is judged
	// alive.
	reportDeletes := h.applyBlockReport(req, receivedAt)
	// 2. Every 10th heartbeat: propose CmdUpdateNodeSpace
	if count%10 == 0 {
		err := fsm.ProposeUpdateNodeSpace(h.deps.Raft, req.NodeId, uint64(req.FreeSpace), uint64(req.ChunkCount))
		if err != nil {
			h.deps.Logger.Warn("failed to update the free-space", "err", err.Error())
		}
	}
	// 3. Dispatch this node's pending repair jobs on the response.
	jobs := h.deps.Scheduler.DispatchForNode(req.NodeId)
	ins := buildRepairInstructions(h.deps.FSM, jobs, h.deps.Logger)
	// 4. Tell the node which replicas to remove: those of deleted files,
	// then those its block report showed to be unwanted.
	deletes := mergeDeletes(h.deps.DeleteBatchLimit,
		h.deps.FSM.DeletionsForNode(req.NodeId, h.deps.DeleteBatchLimit), reportDeletes)
	return &pb.HeartbeatResponse{
		RepairJobs:        ins,
		DeleteChunkIds:    deletes,
		RequestFullReport: requestFull,
	}, nil
}

// applyBlockReport applies the block reports a heartbeat carries and
// returns the chunks the node should delete.
//
// The deletes held back from the node's registration report are offered
// again as added chunks rather than sent as they are: the rules are
// re-applied to the current state, so a copy that has become needed since
// is kept. The node still holds them; had it removed one, its report says
// so and removal wins.
func (h *MetadataServiceHandler) applyBlockReport(req *pb.HeartbeatRequest, receivedAt time.Time) []string {
	added := append(h.takePendingDeletes(req.NodeId), req.AddedChunkIds...)
	var deletes []string
	if len(added) > 0 || len(req.RemovedChunkIds) > 0 {
		deletes = h.deps.Reconciler.ApplyIncremental(req.NodeId, added, req.RemovedChunkIds)
	}
	if req.FullReport {
		full := h.deps.Reconciler.ApplyFull(req.NodeId, req.AllChunkIds, reportTime(req.ReportTimeUnixMs, receivedAt))
		deletes = append(deletes, full...)
	}
	return deletes
}

// setPendingDeletes records the deletes from nodeID's registration report,
// replacing any earlier ones, for its next heartbeat.
func (h *MetadataServiceHandler) setPendingDeletes(nodeID string, ids []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(ids) == 0 {
		delete(h.pendingDeletes, nodeID)
		return
	}
	h.pendingDeletes[nodeID] = ids
}

// takePendingDeletes removes and returns nodeID's pending deletes.
func (h *MetadataServiceHandler) takePendingDeletes(nodeID string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	ids := h.pendingDeletes[nodeID]
	delete(h.pendingDeletes, nodeID)
	return ids
}

// mergeDeletes concatenates the lists in order, dropping repeats, and keeps
// the first limit IDs. Deletes cut by the limit are not lost: deleting
// chunks are listed again on the next heartbeat, and unwanted copies show
// up again in the node's next full report.
func mergeDeletes(limit int, lists ...[]string) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, list := range lists {
		for _, id := range list {
			if len(out) >= limit {
				return out
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

// reportTime returns when a block report was generated: unixMs, or
// receivedAt for a sender that does not set it.
func reportTime(unixMs int64, receivedAt time.Time) time.Time {
	if unixMs <= 0 {
		return receivedAt
	}
	return time.UnixMilli(unixMs)
}

// reviveNode proposes CmdMarkNodeAlive for a node that heartbeated while the
// FSM considered it suspect or dead, and reports whether that succeeded.
// Failures are logged; the next heartbeat will retry.
func (h *MetadataServiceHandler) reviveNode(nodeID string) bool {
	cmd, err := newCommand(fsm.CmdMarkNodeAlive, fsm.CommandMarkNodeAlive{
		NodeID:    nodeID,
		UpdatedAt: time.Now(),
	})
	if err != nil {
		h.deps.Logger.Warn("failed to build mark-alive command", "nodeID", nodeID, "err", err.Error())
		return false
	}
	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		h.deps.Logger.Warn("failed to propose mark-alive", "nodeID", nodeID, "err", err.Error())
		return false
	}
	return true
}

// buildRepairInstructions converts dispatched repair jobs into heartbeat
// instructions, resolving source and target node addresses. An address
// that cannot be resolved is left empty; the job then fails on the storage
// node and is retried by the scheduler.
func buildRepairInstructions(m nodeLookup, jobs []fsm.RepairJob, logger interface {
	Warn(msg string, keyvals ...interface{})
}) []*pb.RepairInstruction {
	addrOf := func(jobID, role, nodeID string) string {
		if nodeID == "" {
			return ""
		}
		node, err := m.GetNode(nodeID)
		if err != nil {
			logger.Warn("repair node lookup failed", "jobID", jobID, "role", role, "nodeID", nodeID, "err", err.Error())
			return ""
		}
		return node.Address
	}

	ins := make([]*pb.RepairInstruction, 0, len(jobs))
	for _, job := range jobs {
		ins = append(ins, &pb.RepairInstruction{
			JobId:        job.JobID,
			ChunkId:      job.ChunkID,
			SourceNodeId: job.SourceNodeID,
			SourceAddr:   addrOf(job.JobID, "source", job.SourceNodeID),
			TargetNodeId: job.TargetNodeID,
			TargetAddr:   addrOf(job.JobID, "target", job.TargetNodeID),
			DeleteSource: job.DeleteSource,
		})
	}
	return ins
}
