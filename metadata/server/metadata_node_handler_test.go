package server

import (
	"context"
	"testing"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// selfRaftAddr returns the raft address of the handler's only server.
func selfRaftAddr(t *testing.T, h *MetadataServiceHandler) string {
	t.Helper()
	cfg := h.deps.Raft.GetConfiguration()
	require.NoError(t, cfg.Error())
	return string(cfg.Configuration().Servers[0].Address)
}

func TestRegisterMetadataNode_StoresEntry(t *testing.T) {
	h := newSingleNodeHandler(t)
	raftAddr := selfRaftAddr(t, h)

	_, err := h.RegisterMetadataNode(context.Background(), &pb.RegisterMetadataNodeRequest{
		NodeId: "node-1", RaftAddr: raftAddr, GrpcAddr: "10.0.0.1:9000",
		Location: &pb.Location{Zone: "blr", Region: "in", Geo: &pb.GeoPoint{Lat: 12.5, Lon: 77.5}},
	})
	require.NoError(t, err)

	e, err := h.deps.FSM.GetMetadataNodeByRaftAddr(raftAddr)
	require.NoError(t, err)
	assert.Equal(t, "node-1", e.NodeID)
	assert.Equal(t, "10.0.0.1:9000", e.GrpcAddr)
	assert.Equal(t, "blr", e.Zone)
	assert.Equal(t, "in", e.Region)
	require.NotNil(t, e.Geo)
	assert.InDelta(t, 77.5, e.Geo.Lon, 0)
}

func TestRegisterMetadataNode_IdempotentNoNewLogEntry(t *testing.T) {
	h := newSingleNodeHandler(t)
	req := &pb.RegisterMetadataNodeRequest{
		NodeId: "node-1", RaftAddr: selfRaftAddr(t, h), GrpcAddr: "10.0.0.1:9000",
		Location: &pb.Location{Zone: "blr"},
	}
	_, err := h.RegisterMetadataNode(context.Background(), req)
	require.NoError(t, err)
	before := h.deps.Raft.LastIndex()

	_, err = h.RegisterMetadataNode(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, before, h.deps.Raft.LastIndex(), "an unchanged entry is not proposed again")

	// A changed entry is.
	req.GrpcAddr = "10.0.0.2:9000"
	_, err = h.RegisterMetadataNode(context.Background(), req)
	require.NoError(t, err)
	e, err := h.deps.FSM.GetMetadataNodeByRaftAddr(req.RaftAddr)
	require.NoError(t, err)
	assert.Equal(t, "10.0.0.2:9000", e.GrpcAddr)
}

func TestRegisterMetadataNode_RejectsNonMembersAndMissingFields(t *testing.T) {
	h := newSingleNodeHandler(t)
	raftAddr := selfRaftAddr(t, h)

	for name, req := range map[string]*pb.RegisterMetadataNodeRequest{
		"unknown node ID":    {NodeId: "intruder", RaftAddr: raftAddr, GrpcAddr: "x:1"},
		"wrong raft address": {NodeId: "node-1", RaftAddr: "10.9.9.9:5000", GrpcAddr: "x:1"},
		"missing node ID":    {RaftAddr: raftAddr, GrpcAddr: "x:1"},
		"missing raft addr":  {NodeId: "node-1", GrpcAddr: "x:1"},
		"missing grpc addr":  {NodeId: "node-1", RaftAddr: raftAddr},
	} {
		_, err := h.RegisterMetadataNode(context.Background(), req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), name)
	}
	_, err := h.deps.FSM.GetMetadataNodeByRaftAddr("10.9.9.9:5000")
	assert.ErrorIs(t, err, fsm.ErrMetadataNodeNotFound)
	_, err = h.deps.FSM.GetMetadataNodeByRaftAddr(raftAddr)
	assert.ErrorIs(t, err, fsm.ErrMetadataNodeNotFound)
}

// A node that is not the leader answers with leaderRedirect: with no leader
// elected that is Unavailable, which callers retry.
func TestRegisterMetadataNode_NotLeader(t *testing.T) {
	// A raft node that was never bootstrapped is a follower with no leader.
	cfg := raft.DefaultConfig()
	cfg.LocalID = "node-2"
	addr, trans := raft.NewInmemTransport("")
	r, err := raft.NewRaft(cfg, fsm.NewEmptyMetadataFsm(logging.NewCLogger()), raft.NewInmemStore(),
		raft.NewInmemStore(), raft.NewInmemSnapshotStore(), trans)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Shutdown().Error() })
	h := NewMetadataServiceHandler(&HandlerDeps{Raft: r, FSM: fsm.NewEmptyMetadataFsm(logging.NewCLogger()), Logger: logging.NewCLogger()})

	_, err = h.RegisterMetadataNode(context.Background(), &pb.RegisterMetadataNodeRequest{
		NodeId: "node-2", RaftAddr: string(addr), GrpcAddr: "x:1",
	})
	assert.Equal(t, codes.Unavailable, status.Code(err), "leader redirect without a leader")
}
