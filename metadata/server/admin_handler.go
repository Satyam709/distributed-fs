package server

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// defaultRepairJobLimit is used when ListRepairJobs limit is <= 0.
	defaultRepairJobLimit = 100
	// maxRepairJobLimit caps ListRepairJobs limit.
	maxRepairJobLimit = 1000
)

// repairStatuses lists every repair job status ListRepairJobs accepts.
var repairStatuses = []fsm.RepairStatus{
	fsm.RepairStatusPending, fsm.RepairStatusInProgress, fsm.RepairStatusDone,
	fsm.RepairStatusFailed, fsm.RepairStatusLost,
}

// AdminServiceHandler serves the read-only AdminService. Every RPC is a
// leader-only read (verifyLeader), so a follower redirects the caller just
// as MetadataService does.
type AdminServiceHandler struct {
	pb.UnimplementedAdminServiceServer
	deps *HandlerDeps
	// meta supplies verifyLeader and its redirect.
	meta *MetadataServiceHandler
}

func NewAdminServiceHandler(deps *HandlerDeps) *AdminServiceHandler {
	return &AdminServiceHandler{deps: deps, meta: NewMetadataServiceHandler(deps)}
}

// ClusterStatus reports the raft state, the metadata peers of the raft
// configuration, every storage node and the chunk health counts.
func (a *AdminServiceHandler) ClusterStatus(ctx context.Context, _ *pb.ClusterStatusRequest) (*pb.ClusterStatusResponse, error) {
	if err := a.meta.verifyLeader(ctx); err != nil {
		return nil, err
	}
	r := a.deps.Raft
	_, leaderID := r.LeaderWithID()

	future := r.GetConfiguration()
	if err := future.Error(); err != nil {
		return nil, status.Errorf(codes.Internal, "reading raft configuration: %v", err)
	}
	servers := future.Configuration().Servers
	peers := make([]*pb.MetadataPeer, 0, len(servers))
	for _, s := range servers {
		peer := &pb.MetadataPeer{
			NodeId:   string(s.ID),
			RaftAddr: string(s.Address),
			Leader:   s.ID == leaderID,
			Suffrage: s.Suffrage.String(),
			Location: topology.Location{}.ToProto(),
		}
		// A member that has not registered yet has no gRPC address or
		// location.
		if e, err := a.deps.FSM.GetMetadataNodeByRaftAddr(string(s.Address)); err == nil {
			peer.GrpcAddr = e.GrpcAddr
			peer.Location = topology.Location{Zone: e.Zone, Region: e.Region, Geo: e.Geo}.ToProto()
		}
		peers = append(peers, peer)
	}

	nodes := a.deps.FSM.GetAllNodes()
	slices.SortFunc(nodes, func(x, y fsm.NodeEntry) int { return strings.Compare(x.NodeID, y.NodeID) })
	storage := make([]*pb.StorageNodeStatus, 0, len(nodes))
	for _, n := range nodes {
		st := &pb.StorageNodeStatus{
			NodeId:     n.NodeID,
			Address:    n.Address,
			Status:     string(n.Status),
			FreeSpace:  n.FreeSpace,
			ChunkCount: n.ChunkCount,
			Location:   nodeLocation(n),
		}
		if seen, ok := a.deps.Watcher.LastSeen(n.NodeID); ok {
			st.LastHeartbeatUnixMs = seen.UnixMilli()
		}
		storage = append(storage, st)
	}

	h := a.deps.FSM.ChunkHealthCounts(a.deps.ReplicationFactor)
	return &pb.ClusterStatusResponse{
		Raft: &pb.RaftStatus{
			LeaderId:     string(leaderID),
			Term:         r.CurrentTerm(),
			CommitIndex:  r.CommitIndex(),
			AppliedIndex: r.AppliedIndex(),
		},
		MetadataNodes: peers,
		StorageNodes:  storage,
		ChunkHealth: &pb.ChunkHealth{
			Healthy:         h.Healthy,
			UnderReplicated: h.UnderReplicated,
			Lost:            h.Lost,
			Allocated:       h.Allocated,
			Deleting:        h.Deleting,
		},
		ReplicationFactor: int32(a.deps.ReplicationFactor),
		MinWriteReplicas:  int32(a.deps.MinWriteReplicas),
		GeneratedAtUnixMs: time.Now().UnixMilli(),
	}, nil
}

// ListRepairJobs lists the repair jobs with the requested status (every
// status when empty), newest first by UpdatedAt, up to repairJobLimit.
func (a *AdminServiceHandler) ListRepairJobs(ctx context.Context, req *pb.ListRepairJobsRequest) (*pb.ListRepairJobsResponse, error) {
	if err := a.meta.verifyLeader(ctx); err != nil {
		return nil, err
	}
	statuses := repairStatuses
	if req.GetStatus() != "" {
		s := fsm.RepairStatus(req.GetStatus())
		if !slices.Contains(repairStatuses, s) {
			return nil, status.Errorf(codes.InvalidArgument, "unknown repair job status %q", req.GetStatus())
		}
		statuses = []fsm.RepairStatus{s}
	}

	var jobs []fsm.RepairJob
	for _, s := range statuses {
		js, err := a.deps.FSM.GetJobsByStatus(s)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "listing repair jobs: %v", err)
		}
		jobs = append(jobs, js...)
	}
	slices.SortFunc(jobs, func(x, y fsm.RepairJob) int {
		return cmp.Or(y.UpdatedAt.Compare(x.UpdatedAt), strings.Compare(x.JobID, y.JobID))
	})
	jobs = jobs[:min(len(jobs), repairJobLimit(req.GetLimit()))]

	out := make([]*pb.RepairJobInfo, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, &pb.RepairJobInfo{
			JobId:           j.JobID,
			ChunkId:         j.ChunkID,
			SourceNodeId:    j.SourceNodeID,
			TargetNodeId:    j.TargetNodeID,
			Status:          string(j.Status),
			Attempts:        j.Attempts,
			Error:           j.Error,
			CreatedAtUnixMs: j.CreatedAt.UnixMilli(),
			UpdatedAtUnixMs: j.UpdatedAt.UnixMilli(),
		})
	}
	return &pb.ListRepairJobsResponse{Jobs: out}, nil
}

// repairJobLimit applies the ListRepairJobs default and cap to limit.
func repairJobLimit(limit int32) int {
	if limit <= 0 {
		return defaultRepairJobLimit
	}
	return min(int(limit), maxRepairJobLimit)
}

// FileLayout returns a file of any status, found by ID or by name, with
// each chunk's replicas. Replicas are listed in ChunkRecord.Replicas order:
// the order the client confirmed them at commit, which is the write chain
// order, followed by replicas added later (by repair or block reports).
func (a *AdminServiceHandler) FileLayout(ctx context.Context, req *pb.FileLayoutRequest) (*pb.FileLayoutResponse, error) {
	if err := a.meta.verifyLeader(ctx); err != nil {
		return nil, err
	}
	if (req.GetFileId() == "") == (req.GetFileName() == "") {
		return nil, status.Error(codes.InvalidArgument, "exactly one of file_id and file_name must be set")
	}

	var file *fsm.FileRecord
	var err error
	if req.GetFileId() != "" {
		file, err = a.deps.FSM.GetFile(req.GetFileId())
	} else {
		file, err = a.deps.FSM.GetFileByName(req.GetFileName())
	}
	if errors.Is(err, fsm.ErrFileNotFound) {
		return nil, status.Errorf(codes.NotFound, "file not found: %s%s", req.GetFileId(), req.GetFileName())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "looking up file: %v", err)
	}

	chunks := make([]*pb.ChunkLayout, 0, len(file.ChunkIDs))
	for _, id := range file.ChunkIDs {
		ck, err := a.deps.FSM.GetChunk(id)
		if errors.Is(err, fsm.ErrChunkNotFound) {
			// A deleted file's chunks are purged as their replicas go.
			continue
		}
		if err != nil {
			return nil, status.Errorf(codes.Internal, "looking up chunk %s: %v", id, err)
		}
		chunks = append(chunks, &pb.ChunkLayout{
			ChunkId:  ck.ChunkID,
			Index:    int32(ck.ChunkIndex),
			Size:     ck.Size,
			Status:   string(ck.Status),
			Replicas: replicaInfos(a.deps.FSM, ck.Replicas),
		})
	}
	return &pb.FileLayoutResponse{File: fileInfo(file), Chunks: chunks}, nil
}

// replicaInfos describes the nodes holding replicas, in the given order. A
// node that is no longer registered carries only its ID.
func replicaInfos(m *fsm.MetadataFSM, nodeIDs []string) []*pb.ReplicaInfo {
	out := make([]*pb.ReplicaInfo, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		info := &pb.ReplicaInfo{NodeId: id, Location: topology.Location{}.ToProto()}
		if n, err := m.GetNode(id); err == nil {
			info.Address = n.Address
			info.NodeStatus = string(n.Status)
			info.Location = nodeLocation(*n)
		}
		out = append(out, info)
	}
	return out
}

// nodeLocation returns the wire location of a storage node.
func nodeLocation(n fsm.NodeEntry) *pb.Location {
	return topology.Location{Zone: n.Zone, Region: n.Region, Geo: n.Geo}.ToProto()
}
