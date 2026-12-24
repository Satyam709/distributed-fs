package server

import (
	"context"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (h *MetadataServiceHandler) CommitChunk(ctx context.Context, req *pb.CommitChunkRequest) (*pb.CommitChunkResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}

	cmd, err := newCommand(fsm.CmdCommitChunk, fsm.CommandCommitChunk{
		ChunkID:     req.ChunkId,
		FileID:      req.FileId,
		NodeIDs:     req.ConfirmedNodes,
		Checksum:    req.Checksum,
		Size:        req.Size,
		CommittedAt: time.Now(),
		MinReplicas: h.deps.MinWriteReplicas,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error creating commit-chunk command: %v", err)
	}

	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		return nil, proposeError("commit chunk", err)
	}

	replicas, err := h.deps.FSM.ReplicaView(req.ChunkId)
	if err != nil {
		h.deps.Logger.Warn("cannot check chunk replicas after commit", "chunkID", req.ChunkId, "err", err.Error())
	} else if replicas.Durable < h.deps.ReplicationFactor {
		h.deps.Scheduler.RequestRepair(req.ChunkId)
	}

	return &pb.CommitChunkResponse{Success: true}, nil
}

func (h *MetadataServiceHandler) GetChunkLocations(ctx context.Context, req *pb.GetChunkLocationsRequest) (*pb.GetChunkLocationsResponse, error) {
	if err := h.verifyLeader(ctx); err != nil {
		return nil, err
	}

	nodes, err := h.deps.FSM.GetChunkLocations(req.ChunkId)
	if err != nil {
		if err == fsm.ErrChunkNotFound {
			return nil, status.Errorf(codes.NotFound, "chunk not found: %s", req.ChunkId)
		}
		return nil, status.Errorf(codes.Internal, "error fetching chunk locations: %v", err)
	}

	return &pb.GetChunkLocationsResponse{Nodes: nodeInfos(nodes)}, nil
}

// ReplacePipelineNode picks live nodes, other than the excluded ones, for a
// chunk of a file that is still being uploaded, so the client can rebuild
// its write pipeline after a node fails. It asks for count nodes (the
// replication factor when count <= 0, and never more) and returns what
// placement found, possibly fewer. It proposes nothing.
func (h *MetadataServiceHandler) ReplacePipelineNode(ctx context.Context, req *pb.ReplacePipelineNodeRequest) (*pb.ReplacePipelineNodeResponse, error) {
	if err := h.verifyLeader(ctx); err != nil {
		return nil, err
	}

	chunk, err := h.deps.FSM.GetChunk(req.ChunkId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "chunk not found: %s", req.ChunkId)
	}
	if chunk.FileID != req.FileId {
		return nil, status.Errorf(codes.InvalidArgument, "chunk %s belongs to file %q, not %q",
			req.ChunkId, chunk.FileID, req.FileId)
	}
	if chunk.Status == fsm.ChunkStatusDeleting {
		return nil, status.Errorf(codes.NotFound, "chunk %s is being deleted", req.ChunkId)
	}
	file, err := h.deps.FSM.GetFile(chunk.FileID)
	if err != nil || file.Status != fsm.FileStatusCreating {
		return nil, status.Errorf(codes.NotFound, "file %s is not being uploaded", chunk.FileID)
	}

	live, err := h.deps.FSM.GetLiveNodes()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error getting live nodes: %v", err)
	}
	excluded := make([]fsm.NodeEntry, 0, len(req.ExcludeNodeIds))
	for _, id := range req.ExcludeNodeIds {
		excluded = append(excluded, fsm.NodeEntry{NodeID: id})
	}
	rf := h.deps.ReplicationFactor
	count := rf
	if req.Count > 0 {
		count = min(int(req.Count), rf)
	}

	// A short result is still useful: the client decides whether it meets
	// the write quorum.
	nodes, _ := h.deps.TargetPlacement.SelectNodes(live, req.ChunkId, int(file.ChunkSize), count, excluded...)
	if len(nodes) == 0 {
		return nil, status.Errorf(codes.ResourceExhausted, "no storage node available for chunk %s", req.ChunkId)
	}

	return &pb.ReplacePipelineNodeResponse{
		Nodes:             nodeInfos(nodes),
		MinWriteReplicas:  int32(h.deps.MinWriteReplicas),
		ReplicationFactor: int32(rf),
	}, nil
}

func (h *MetadataServiceHandler) ReportCorruption(ctx context.Context, req *pb.ReportCorruptionRequest) (*pb.ReportCorruptionResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}

	cmd, err := newCommand(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{
		ChunkID:   req.ChunkId,
		NodeID:    req.ReporterId,
		EvictedAt: time.Now(),
		Reason:    "corruption reported by node",
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error creating eviction command: %v", err)
	}

	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		return nil, proposeError("evict corrupt replica", err)
	}

	// If the chunk is now under-replicated, queue it for repair (non-blocking).
	h.deps.Scheduler.RequestRepair(req.ChunkId)

	return &pb.ReportCorruptionResponse{Success: true}, nil
}
