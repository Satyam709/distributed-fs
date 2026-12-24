package server

import (
	"context"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RegisterMetadataNode records a metadata node's addresses and location; a
// follower calls it for itself on the leader. Only a member of the raft
// configuration, identified by its server ID and raft address, may
// register. An entry that is already stored unchanged is not proposed
// again, so repeated calls are cheap.
func (h *MetadataServiceHandler) RegisterMetadataNode(ctx context.Context, req *pb.RegisterMetadataNodeRequest) (*pb.RegisterMetadataNodeResponse, error) {
	if err := h.verifyLeader(ctx); err != nil {
		return nil, err
	}
	if req.GetNodeId() == "" || req.GetRaftAddr() == "" || req.GetGrpcAddr() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id, raft_addr and grpc_addr are required")
	}
	member, err := h.isRaftMember(req.GetNodeId(), req.GetRaftAddr())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read raft configuration: %v", err)
	}
	if !member {
		return nil, status.Errorf(codes.InvalidArgument, "%s at %s is not a member of the raft configuration",
			req.GetNodeId(), req.GetRaftAddr())
	}

	loc := topology.FromProto(req.GetLocation())
	want := fsm.MetadataNodeEntry{
		NodeID:   req.GetNodeId(),
		RaftAddr: req.GetRaftAddr(),
		GrpcAddr: req.GetGrpcAddr(),
		Zone:     loc.Zone,
		Region:   loc.Region,
		Geo:      loc.Geo,
	}
	if got, err := h.deps.FSM.GetMetadataNodeByRaftAddr(want.RaftAddr); err == nil && sameMetadataNode(got, want) {
		return &pb.RegisterMetadataNodeResponse{}, nil
	}

	cmd, err := newCommand(fsm.CmdRegisterMetadataNode, fsm.CommandRegisterMetadataNode{
		NodeID:   want.NodeID,
		RaftAddr: want.RaftAddr,
		GrpcAddr: want.GrpcAddr,
		Location: loc,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "build register metadata node command: %v", err)
	}
	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		return nil, proposeError("register metadata node", err)
	}
	return &pb.RegisterMetadataNodeResponse{}, nil
}

// isRaftMember reports whether the raft configuration holds a server with
// this ID and address.
func (h *MetadataServiceHandler) isRaftMember(id, addr string) (bool, error) {
	f := h.deps.Raft.GetConfiguration()
	if err := f.Error(); err != nil {
		return false, err
	}
	for _, s := range f.Configuration().Servers {
		if s.ID == raft.ServerID(id) && s.Address == raft.ServerAddress(addr) {
			return true, nil
		}
	}
	return false, nil
}

func sameMetadataNode(a, b fsm.MetadataNodeEntry) bool {
	if a.NodeID != b.NodeID || a.RaftAddr != b.RaftAddr || a.GrpcAddr != b.GrpcAddr ||
		a.Zone != b.Zone || a.Region != b.Region || (a.Geo == nil) != (b.Geo == nil) {
		return false
	}
	return a.Geo == nil || *a.Geo == *b.Geo
}
