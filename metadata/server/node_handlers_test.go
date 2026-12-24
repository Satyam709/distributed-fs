package server

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHeartbeat_CarriesDeleteInstructions(t *testing.T) {
	h := newSingleNodeHandler(t)
	h.deps.Scheduler = scheduler.NewRepairScheduler(raftProposer{r: h.deps.Raft}, h.deps.FSM, nil, nil, scheduler.SchedulerConfig{})
	h.deps.Watcher = watcher.NewNodeWatcher(h.deps.FSM, nil, nil, watcher.WatcherConfig{})
	h.deps.Reports = reconcile.NewWorker(reconcile.NewReconciler(h.deps.FSM, nil, nil, 1))
	h.deps.DeleteBatchLimit = 1
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	for _, name := range []string{"x", "y"} {
		_, err := h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: createCompleteFile(t, h, name)})
		require.NoError(t, err)
	}

	resp, err := h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a"})
	require.NoError(t, err)
	assert.Equal(t, []string{"ck-x"}, resp.GetDeleteChunkIds(), "capped at DeleteBatchLimit")

	h.deps.DeleteBatchLimit = 10
	resp, err = h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a"})
	require.NoError(t, err)
	assert.Equal(t, []string{"ck-x", "ck-y"}, resp.GetDeleteChunkIds())
}

// raftProposer proposes through the handler's raft, as the app's does.
type raftProposer struct{ r *raft.Raft }

func (p raftProposer) IsLeader() bool { return p.r.State() == raft.Leader }

func (p raftProposer) Propose(cmd fsm.MetadataCommand) error { return fsm.Propose(p.r, cmd) }

// newReconcilingHandler returns a single-node handler with a scheduler,
// watcher and report worker (replication factor 2, not started: tests call
// Drain), and alive nodes a and b.
func newReconcilingHandler(t *testing.T) *MetadataServiceHandler {
	t.Helper()
	h := newSingleNodeHandler(t)
	p := raftProposer{r: h.deps.Raft}
	h.deps.Scheduler = scheduler.NewRepairScheduler(p, h.deps.FSM, nil, nil, scheduler.SchedulerConfig{ReplicationFactor: 2})
	h.deps.Watcher = watcher.NewNodeWatcher(h.deps.FSM, p, nil, watcher.WatcherConfig{})
	h.deps.Reports = reconcile.NewWorker(reconcile.NewReconciler(h.deps.FSM, p, h.deps.Scheduler, 2))
	h.deps.DeleteBatchLimit = 10
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	registerNode(t, h, "node-b", "10.0.0.2:4000")
	return h
}

func replicasOf(t *testing.T, h *MetadataServiceHandler, chunkID string) []string {
	t.Helper()
	ck, err := h.deps.FSM.GetChunk(chunkID)
	require.NoError(t, err)
	return ck.Replicas
}

func heartbeat(t *testing.T, h *MetadataServiceHandler, req *pb.HeartbeatRequest) *pb.HeartbeatResponse {
	t.Helper()
	resp, err := h.Heartbeat(context.Background(), req)
	require.NoError(t, err)
	return resp
}

func TestHeartbeat_ReturnsWithoutApplyingReport(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x") // ck-x on node-a only

	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a", RemovedChunkIds: []string{"ck-x"}})
	assert.Equal(t, []string{"node-a"}, replicasOf(t, h, "ck-x"), "no proposal on the RPC path")

	h.deps.Reports.Drain()
	assert.Empty(t, replicasOf(t, h, "ck-x"))
}

func TestHeartbeat_AppliesIncrementalReport(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x")

	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-b", AddedChunkIds: []string{"ck-x", "orphan"}})
	h.deps.Reports.Drain()
	assert.Equal(t, []string{"node-a", "node-b"}, replicasOf(t, h, "ck-x"), "under-replicated copy adopted")

	resp := heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-b"})
	assert.Equal(t, []string{"orphan"}, resp.GetDeleteChunkIds(), "delivered on the next heartbeat")
}

func TestHeartbeat_AppliesFullReport(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x")

	// A report taken before the commit keeps the chunk...
	before := time.Now().Add(-time.Hour).UnixMilli()
	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a", FullReport: true, ReportTimeUnixMs: before})
	h.deps.Reports.Drain()
	assert.Equal(t, []string{"node-a"}, replicasOf(t, h, "ck-x"))

	// ...one taken after it evicts the missing replica (the report time has
	// millisecond precision, so step past the commit).
	time.Sleep(2 * time.Millisecond)
	heartbeat(t, h, &pb.HeartbeatRequest{
		NodeId: "node-a", FullReport: true, AllChunkIds: []string{"orphan"}, ReportTimeUnixMs: time.Now().UnixMilli(),
	})
	h.deps.Reports.Drain()
	assert.Empty(t, replicasOf(t, h, "ck-x"))
	assert.Equal(t, []string{"orphan"}, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"}).GetDeleteChunkIds())
}

func TestHeartbeat_FutureReportTimeIsClampedToReceipt(t *testing.T) {
	h := newReconcilingHandler(t)

	// The storage node's clock runs an hour ahead.
	future := time.Now().Add(time.Hour).UnixMilli()
	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a", FullReport: true, ReportTimeUnixMs: future})
	createCompleteFile(t, h, "x") // committed after the report arrived, before it is applied
	h.deps.Reports.Drain()

	assert.Equal(t, []string{"node-a"}, replicasOf(t, h, "ck-x"))
}

func TestReportTime(t *testing.T) {
	received := time.UnixMilli(1_000_000)
	assert.Equal(t, received, reportTime(0, received), "unset")
	assert.Equal(t, time.UnixMilli(999_000), reportTime(999_000, received))
	assert.Equal(t, received, reportTime(2_000_000, received), "never after receipt")
}

func TestHeartbeat_MergesAndCapsDeletes(t *testing.T) {
	h := newReconcilingHandler(t)
	_, err := h.DeleteFile(context.Background(), &pb.DeleteFileRequest{FileId: createCompleteFile(t, h, "x")})
	require.NoError(t, err)
	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a", AddedChunkIds: []string{"ck-x", "o1", "o2", "o3"}})
	h.deps.Reports.Drain()

	h.deps.DeleteBatchLimit = 3
	resp := heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"})
	assert.Equal(t, []string{"ck-x", "o1"}, resp.GetDeleteChunkIds(), "deduplicated and capped")
	resp = heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"})
	assert.Equal(t, []string{"ck-x", "o2", "o3"}, resp.GetDeleteChunkIds(), "the rest follows")
}

func TestHeartbeat_RequestsFullReport(t *testing.T) {
	h := newReconcilingHandler(t)
	propose := func(typ fsm.MetadataCmdType, payload any) {
		require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, typ, payload)))
	}

	fullReport := func(nodeID string) *pb.HeartbeatResponse {
		return heartbeat(t, h, &pb.HeartbeatRequest{NodeId: nodeID, FullReport: true, ReportTimeUnixMs: time.Now().UnixMilli()})
	}

	// No full report from node-a in this term yet. The request is repeated
	// until one arrives: a lost response must not lose it.
	for range 3 {
		assert.True(t, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"}).GetRequestFullReport(), "none received this term")
	}
	assert.False(t, fullReport("node-a").GetRequestFullReport(), "the report answers the request")
	assert.False(t, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"}).GetRequestFullReport())
	fullReport("node-b")

	propose(fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{NodeID: "node-a", UpdatedAt: time.Now()})
	resp := heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"})
	assert.False(t, resp.GetRequestFullReport(), "a suspect node's replicas were never evicted")

	propose(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "node-a", UpdatedAt: time.Now()})
	resp = heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"})
	assert.True(t, resp.GetRequestFullReport(), "revived from dead")
	node, err := h.deps.FSM.GetNode("node-a")
	require.NoError(t, err)
	assert.Equal(t, fsm.NodeStatusAlive, node.Status)
	assert.True(t, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"}).GetRequestFullReport(), "still asked")
	assert.False(t, fullReport("node-a").GetRequestFullReport())

	// Reports pile up faster than they are applied: the queue overflows.
	overflowed := false
	for i := 0; i < 1000 && !overflowed; i++ {
		resp = heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-b", AddedChunkIds: []string{"o1"}})
		overflowed = resp.GetRequestFullReport()
	}
	assert.True(t, overflowed, "an overflowing report queue asks for a full report")
	assert.True(t, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-b"}).GetRequestFullReport(), "still asked")
	assert.False(t, fullReport("node-b").GetRequestFullReport())
}

func TestRegisterNode_ReportIsAppliedInTheBackground(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x")

	// node-a restarts having lost ck-x and kept an orphan.
	_, err := h.RegisterNode(context.Background(), &pb.RegisterNodeRequest{
		NodeId: "node-a", Address: "10.0.0.1:4000", ChunkIds: []string{"orphan"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"node-a"}, replicasOf(t, h, "ck-x"), "not applied on the RPC path")

	h.deps.Reports.Drain()
	assert.Empty(t, replicasOf(t, h, "ck-x"), "the lost replica is evicted")
	assert.Equal(t, []string{"orphan"}, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"}).GetDeleteChunkIds())
	assert.Empty(t, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"}).GetDeleteChunkIds(), "sent once")
}

func TestHeartbeat_NewTermDropsLeaderLocalState(t *testing.T) {
	h := newReconcilingHandler(t)
	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a", AddedChunkIds: []string{"orphan"}})
	h.deps.Reports.Drain()

	// As if leadership was lost and regained since.
	h.mu.Lock()
	h.term--
	h.mu.Unlock()

	resp := heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"})
	assert.Empty(t, resp.GetDeleteChunkIds())
	assert.True(t, resp.GetRequestFullReport(), "reports dropped with the old term are asked for again")
	h.mu.Lock()
	assert.Equal(t, map[string]int{"node-a": 1}, h.heartbeatsCount, "counts restart in the new term")
	h.mu.Unlock()
	assert.True(t, heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"}).GetRequestFullReport(), "asked until received")
}

func TestRegisterNode_PendingDeleteIsRecheckedAgainstCurrentState(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x") // ck-x on node-a
	require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdAddChunkReplica,
		fsm.CommandAddChunkReplica{ChunkID: "ck-x", NodeID: "node-b"})))
	ctx := context.Background()

	// node-c registers with a surplus copy of ck-x (already at RF 2)...
	_, err := h.RegisterNode(ctx, &pb.RegisterNodeRequest{NodeId: "node-c", Address: "10.0.0.3:4000", ChunkIds: []string{"ck-x"}})
	require.NoError(t, err)
	h.deps.Reports.Drain()
	// ...but before its next heartbeat node-b loses its copy.
	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-b", RemovedChunkIds: []string{"ck-x"}})
	h.deps.Reports.Drain()

	resp := heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-c"})
	assert.Empty(t, resp.GetDeleteChunkIds(), "the copy is needed now")
}

func TestHeartbeat_DeadNodeLosesPendingDeletes(t *testing.T) {
	h := newReconcilingHandler(t)
	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a", AddedChunkIds: []string{"orphan"}})
	h.deps.Reports.Drain()
	require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdMarkNodeDead,
		fsm.CommandMarkNodeDead{NodeID: "node-a", UpdatedAt: time.Now()})))

	resp := heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"})
	assert.Empty(t, resp.GetDeleteChunkIds(), "decided before it died; its full report decides again")
	assert.True(t, resp.GetRequestFullReport())
}

func TestBuildRepairInstructions_IncludesSourceAndTargetAddresses(t *testing.T) {
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	now := time.Now()

	applyFSMCommand(t, m, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID: "node-src", Address: "10.0.0.1:4000", FreeSpace: 1024, CreatedAt: now,
	})
	applyFSMCommand(t, m, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID: "node-dst", Address: "10.0.0.2:4000", FreeSpace: 1024, CreatedAt: now,
	})

	job := fsm.RepairJob{
		JobID:        "job-1",
		ChunkID:      "chunk-1",
		SourceNodeID: "node-src",
		TargetNodeID: "node-dst",
		Dispatches:   2,
	}

	ins := buildRepairInstructions(m, []fsm.RepairJob{job}, logging.NewCLogger())
	require.Len(t, ins, 1)
	assert.Equal(t, "job-1", ins[0].GetJobId())
	assert.Equal(t, "chunk-1", ins[0].GetChunkId())
	assert.Equal(t, "node-src", ins[0].GetSourceNodeId())
	assert.Equal(t, "10.0.0.1:4000", ins[0].GetSourceAddr())
	assert.Equal(t, "node-dst", ins[0].GetTargetNodeId())
	assert.Equal(t, "10.0.0.2:4000", ins[0].GetTargetAddr())
	assert.Equal(t, uint64(2), ins[0].GetDispatchToken())
}

func TestBuildRepairInstructions_UnknownNodeLeavesAddressEmpty(t *testing.T) {
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())

	ins := buildRepairInstructions(m, []fsm.RepairJob{{JobID: "job-1", SourceNodeID: "ghost"}}, logging.NewCLogger())
	require.Len(t, ins, 1)
	assert.Empty(t, ins[0].GetSourceAddr())
	assert.Empty(t, ins[0].GetTargetAddr())
}

func applyFSMCommand(t *testing.T, m *fsm.MetadataFSM, typ fsm.MetadataCmdType, payload any) {
	t.Helper()

	raw, err := json.Marshal(payload)
	require.NoError(t, err)

	cmdRaw, err := json.Marshal(fsm.MetadataCommand{Type: typ, Payload: raw})
	require.NoError(t, err)

	if out := m.Apply(&raft.Log{Data: cmdRaw}); out != nil {
		require.NoError(t, out.(error))
	}
}

// fakeClock is a settable clock for the NodeWatcher.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestRegisterNodeAndHeartbeat_ObserveLiveness(t *testing.T) {
	h := newReconcilingHandler(t)
	clock := &fakeClock{now: time.Unix(1_000_000, 0)}
	h.deps.Watcher = watcher.NewNodeWatcher(h.deps.FSM, raftProposer{r: h.deps.Raft}, nil, watcher.WatcherConfig{Now: clock.Now})
	ctx := context.Background()

	_, seen := h.deps.Watcher.LastSeen("node-c")
	require.False(t, seen)

	_, err := h.RegisterNode(ctx, &pb.RegisterNodeRequest{NodeId: "node-c", Address: "10.0.0.3:4000"})
	require.NoError(t, err)
	at, seen := h.deps.Watcher.LastSeen("node-c")
	require.True(t, seen, "registration counts as a heartbeat")
	assert.Equal(t, clock.Now(), at)

	clock.Advance(7 * time.Second)
	heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-c"})
	at, seen = h.deps.Watcher.LastSeen("node-c")
	require.True(t, seen)
	assert.Equal(t, clock.Now(), at, "a heartbeat refreshes the last-seen time")
}

func TestHeartbeat_RevivesSuspectAndDeadNodes(t *testing.T) {
	for _, tc := range []struct {
		status fsm.NodeStatus
		typ    fsm.MetadataCmdType
		cmd    any
	}{
		{fsm.NodeStatusSuspect, fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{NodeID: "node-a", UpdatedAt: time.Now()}},
		{fsm.NodeStatusDead, fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "node-a", UpdatedAt: time.Now()}},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			h := newReconcilingHandler(t)
			require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, tc.typ, tc.cmd)))
			node, err := h.deps.FSM.GetNode("node-a")
			require.NoError(t, err)
			require.Equal(t, tc.status, node.Status)

			heartbeat(t, h, &pb.HeartbeatRequest{NodeId: "node-a"})

			node, err = h.deps.FSM.GetNode("node-a")
			require.NoError(t, err)
			assert.Equal(t, fsm.NodeStatusAlive, node.Status, "the heartbeat proposed MarkNodeAlive")
			_, seen := h.deps.Watcher.LastSeen("node-a")
			assert.True(t, seen, "the heartbeat was observed")
		})
	}
}

func TestRegisterNode_StoresLocation(t *testing.T) {
	h := newReconcilingHandler(t)
	_, err := h.RegisterNode(context.Background(), &pb.RegisterNodeRequest{
		NodeId: "node-c", Address: "10.0.0.3:4000",
		Location: &pb.Location{Zone: "blr", Region: "in", Geo: &pb.GeoPoint{Lat: 12.5, Lon: 77.5}},
	})
	require.NoError(t, err)

	n, err := h.deps.FSM.GetNode("node-c")
	require.NoError(t, err)
	assert.Equal(t, "blr", n.Zone)
	assert.Equal(t, "in", n.Region)
	assert.Equal(t, &topology.Geo{Lat: 12.5, Lon: 77.5}, n.Geo)

	info := nodeInfos([]fsm.NodeEntry{*n})
	require.Len(t, info, 1)
	assert.Equal(t, "blr", info[0].GetLocation().GetZone())
	assert.InDelta(t, 77.5, info[0].GetLocation().GetGeo().GetLon(), 0)
}
