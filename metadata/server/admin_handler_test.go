package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newAdminHandler returns an AdminServiceHandler over a one-node raft
// cluster (see newSingleNodeHandler) with a watcher on a fake clock.
func newAdminHandler(t *testing.T) (*AdminServiceHandler, *fakeClock) {
	t.Helper()
	h := newSingleNodeHandler(t)
	clock := &fakeClock{now: time.UnixMilli(1_700_000_000_000)}
	h.deps.Watcher = watcher.NewNodeWatcher(h.deps.FSM, raftProposer{r: h.deps.Raft}, nil,
		watcher.WatcherConfig{Now: clock.Now})
	return NewAdminServiceHandler(h.deps), clock
}

func propose(t *testing.T, a *AdminServiceHandler, typ fsm.MetadataCmdType, payload any) {
	t.Helper()
	require.NoError(t, fsm.Propose(a.deps.Raft, mustCommand(t, typ, payload)))
}

func TestAdminClusterStatus(t *testing.T) {
	a, clock := newAdminHandler(t)
	ctx := context.Background()

	cfg := a.deps.Raft.GetConfiguration()
	require.NoError(t, cfg.Error())
	raftAddr := string(cfg.Configuration().Servers[0].Address)
	propose(t, a, fsm.CmdRegisterMetadataNode, fsm.CommandRegisterMetadataNode{
		NodeID: "node-1", RaftAddr: raftAddr, GrpcAddr: "10.0.0.1:9000",
		Location: topology.Location{Zone: "blr", Geo: &topology.Geo{Lat: 12.5, Lon: 77.5}},
	})
	for _, id := range []string{"store-b", "store-a"} {
		propose(t, a, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
			NodeID: id, Address: id + ":4000", FreeSpace: 1 << 30, CreatedAt: time.Now(),
			Location: topology.Location{Region: "in"},
		})
	}
	a.deps.Watcher.Observe("store-a")

	resp, err := a.ClusterStatus(ctx, &pb.ClusterStatusRequest{})
	require.NoError(t, err)

	assert.Equal(t, "node-1", resp.GetRaft().GetLeaderId())
	assert.Positive(t, resp.GetRaft().GetTerm())
	assert.Positive(t, resp.GetRaft().GetCommitIndex())
	assert.Positive(t, resp.GetRaft().GetAppliedIndex())

	require.Len(t, resp.GetMetadataNodes(), 1)
	peer := resp.GetMetadataNodes()[0]
	assert.Equal(t, "node-1", peer.GetNodeId())
	assert.Equal(t, raftAddr, peer.GetRaftAddr())
	assert.Equal(t, "10.0.0.1:9000", peer.GetGrpcAddr())
	assert.True(t, peer.GetLeader())
	assert.Equal(t, "Voter", peer.GetSuffrage())
	assert.Equal(t, "blr", peer.GetLocation().GetZone())
	assert.InDelta(t, 77.5, peer.GetLocation().GetGeo().GetLon(), 0)

	nodes := resp.GetStorageNodes()
	require.Len(t, nodes, 2)
	assert.Equal(t, "store-a", nodes[0].GetNodeId(), "sorted by node ID")
	assert.Equal(t, "store-b", nodes[1].GetNodeId())
	assert.Equal(t, "store-a:4000", nodes[0].GetAddress())
	assert.Equal(t, "alive", nodes[0].GetStatus())
	assert.Equal(t, uint64(1<<30), nodes[0].GetFreeSpace())
	assert.Equal(t, "in", nodes[0].GetLocation().GetRegion())
	assert.Nil(t, nodes[0].GetLocation().GetGeo(), "a node without geo is unplaced")
	assert.Equal(t, clock.Now().UnixMilli(), nodes[0].GetLastHeartbeatUnixMs())
	assert.Zero(t, nodes[1].GetLastHeartbeatUnixMs(), "never seen by this leader")

	assert.Equal(t, int32(1), resp.GetReplicationFactor())
	assert.Equal(t, int32(1), resp.GetMinWriteReplicas())
	assert.Positive(t, resp.GetGeneratedAtUnixMs())
	assert.Equal(t, &pb.ChunkHealth{}, resp.GetChunkHealth())
}

func TestAdminClusterStatus_UnregisteredPeerHasNoLocation(t *testing.T) {
	a, _ := newAdminHandler(t)
	resp, err := a.ClusterStatus(context.Background(), &pb.ClusterStatusRequest{})
	require.NoError(t, err)
	require.Len(t, resp.GetMetadataNodes(), 1)
	assert.Empty(t, resp.GetMetadataNodes()[0].GetGrpcAddr())
	assert.NotNil(t, resp.GetMetadataNodes()[0].GetLocation())
	assert.Empty(t, resp.GetStorageNodes())
}

func TestAdminClusterStatus_CountsChunkHealth(t *testing.T) {
	a, _ := newAdminHandler(t)
	ctx := context.Background()
	propose(t, a, fsm.CmdRegisterNode, fsm.CommandRegisterNode{NodeID: "n1", Address: "n1:1", FreeSpace: 1 << 30, CreatedAt: time.Now()})
	propose(t, a, fsm.CmdCreateFile, fsm.CommandCreateFile{
		FileID: "f", FileName: "f.txt", FileSize: 20, ChunkSize: 10, ChunkIDs: []string{"c0", "c1"}, CreatedAt: time.Now(),
	})
	propose(t, a, fsm.CmdCommitChunk, fsm.CommandCommitChunk{
		ChunkID: "c0", FileID: "f", NodeIDs: []string{"n1"}, Checksum: []byte{1}, Size: 10, CommittedAt: time.Now(),
	})

	resp, err := a.ClusterStatus(ctx, &pb.ClusterStatusRequest{})
	require.NoError(t, err)
	assert.Equal(t, &pb.ChunkHealth{Healthy: 1, Allocated: 1}, resp.GetChunkHealth())
}

func TestAdminListRepairJobs(t *testing.T) {
	a, _ := newAdminHandler(t)
	ctx := context.Background()
	base := time.UnixMilli(1_700_000_000_000)
	for i := range 5 {
		propose(t, a, fsm.CmdCreateRepairJob, fsm.CommandCreateRepairJob{
			JobID: fmt.Sprintf("job-%d", i), ChunkID: fmt.Sprintf("c%d", i),
			SourceNode: "src", TargetNode: "dst", CreatedAt: base.Add(time.Duration(i) * time.Second),
		})
	}
	// job-0 is the oldest but was updated last.
	propose(t, a, fsm.CmdUpdateRepairJob, fsm.CommandUpdateRepairJob{
		JobID: "job-0", Status: fsm.RepairStatusFailed, Error: "boom", UpdatedAt: base.Add(time.Minute),
	})

	ids := func(jobs []*pb.RepairJobInfo) []string {
		var out []string
		for _, j := range jobs {
			out = append(out, j.GetJobId())
		}
		return out
	}

	resp, err := a.ListRepairJobs(ctx, &pb.ListRepairJobsRequest{})
	require.NoError(t, err)
	assert.Equal(t, []string{"job-0", "job-4", "job-3", "job-2", "job-1"}, ids(resp.GetJobs()), "newest update first")
	first := resp.GetJobs()[0]
	assert.Equal(t, "c0", first.GetChunkId())
	assert.Equal(t, "src", first.GetSourceNodeId())
	assert.Equal(t, "dst", first.GetTargetNodeId())
	assert.Equal(t, "failed", first.GetStatus())
	assert.Equal(t, uint64(1), first.GetAttempts())
	assert.Equal(t, "boom", first.GetError())
	assert.Equal(t, base.UnixMilli(), first.GetCreatedAtUnixMs())
	assert.Equal(t, base.Add(time.Minute).UnixMilli(), first.GetUpdatedAtUnixMs())

	resp, err = a.ListRepairJobs(ctx, &pb.ListRepairJobsRequest{Status: "pending", Limit: 2})
	require.NoError(t, err)
	assert.Equal(t, []string{"job-4", "job-3"}, ids(resp.GetJobs()))

	resp, err = a.ListRepairJobs(ctx, &pb.ListRepairJobsRequest{Status: "done"})
	require.NoError(t, err)
	assert.Empty(t, resp.GetJobs())

	_, err = a.ListRepairJobs(ctx, &pb.ListRepairJobsRequest{Status: "bogus"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestRepairJobLimit(t *testing.T) {
	for in, want := range map[int32]int{-1: 100, 0: 100, 1: 1, 500: 500, 1000: 1000, 5000: 1000} {
		assert.Equal(t, want, repairJobLimit(in), "limit %d", in)
	}
}

func TestAdminFileLayout(t *testing.T) {
	a, _ := newAdminHandler(t)
	ctx := context.Background()
	for _, id := range []string{"n1", "n2", "n3"} {
		propose(t, a, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
			NodeID: id, Address: id + ":1", FreeSpace: 1 << 30, CreatedAt: time.Now(),
			Location: topology.Location{Zone: "z-" + id},
		})
	}
	propose(t, a, fsm.CmdCreateFile, fsm.CommandCreateFile{
		FileID: "f", FileName: "dir/f.txt", FileSize: 15, ChunkSize: 10, ChunkIDs: []string{"c0", "c1"}, CreatedAt: time.Now(),
	})
	propose(t, a, fsm.CmdCommitChunk, fsm.CommandCommitChunk{
		ChunkID: "c0", FileID: "f", NodeIDs: []string{"n3", "n1", "n2"}, Checksum: []byte{1}, Size: 10, CommittedAt: time.Now(),
	})
	propose(t, a, fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{NodeID: "n1", UpdatedAt: time.Now()})

	byID, err := a.FileLayout(ctx, &pb.FileLayoutRequest{FileId: "f"})
	require.NoError(t, err)
	byName, err := a.FileLayout(ctx, &pb.FileLayoutRequest{FileName: "dir/f.txt"})
	require.NoError(t, err)
	assert.Equal(t, byID.String(), byName.String())

	assert.Equal(t, "f", byID.GetFile().GetFileId())
	assert.Equal(t, "creating", byID.GetFile().GetStatus(), "a file still uploading is returned")
	require.Len(t, byID.GetChunks(), 2)

	c0 := byID.GetChunks()[0]
	assert.Equal(t, "c0", c0.GetChunkId())
	assert.Equal(t, int32(0), c0.GetIndex())
	assert.Equal(t, int64(10), c0.GetSize())
	assert.Equal(t, "complete", c0.GetStatus())
	require.Len(t, c0.GetReplicas(), 3)
	var order []string
	for _, r := range c0.GetReplicas() {
		order = append(order, r.GetNodeId())
	}
	assert.Equal(t, []string{"n3", "n1", "n2"}, order, "chain order, as confirmed")
	assert.Equal(t, "n1:1", c0.GetReplicas()[1].GetAddress())
	assert.Equal(t, "suspect", c0.GetReplicas()[1].GetNodeStatus())
	assert.Equal(t, "z-n1", c0.GetReplicas()[1].GetLocation().GetZone())

	c1 := byID.GetChunks()[1]
	assert.Equal(t, int32(1), c1.GetIndex())
	assert.Equal(t, "allocated", c1.GetStatus())
	assert.Empty(t, c1.GetReplicas())
}

func TestAdminFileLayout_Errors(t *testing.T) {
	a, _ := newAdminHandler(t)
	ctx := context.Background()

	_, err := a.FileLayout(ctx, &pb.FileLayoutRequest{})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "neither set")
	_, err = a.FileLayout(ctx, &pb.FileLayoutRequest{FileId: "f", FileName: "f"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "both set")
	_, err = a.FileLayout(ctx, &pb.FileLayoutRequest{FileId: "nope"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	_, err = a.FileLayout(ctx, &pb.FileLayoutRequest{FileName: "nope"})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestReplicaInfos_UnregisteredNode(t *testing.T) {
	a, _ := newAdminHandler(t)
	infos := replicaInfos(a.deps.FSM, []string{"ghost"})
	require.Len(t, infos, 1)
	assert.Equal(t, "ghost", infos[0].GetNodeId())
	assert.Empty(t, infos[0].GetAddress())
	assert.Empty(t, infos[0].GetNodeStatus())
}
