package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHeartbeat_CarriesDeleteInstructions(t *testing.T) {
	h := newSingleNodeHandler(t)
	h.deps.Scheduler = scheduler.NewRepairScheduler(nil, h.deps.FSM, nil, nil, scheduler.SchedulerConfig{})
	h.deps.Watcher = watcher.NewNodeWatcher(h.deps.FSM, nil, nil, watcher.WatcherConfig{})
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
// watcher and reconciler (replication factor 2), and alive nodes a and b.
func newReconcilingHandler(t *testing.T) *MetadataServiceHandler {
	t.Helper()
	h := newSingleNodeHandler(t)
	p := raftProposer{r: h.deps.Raft}
	h.deps.Scheduler = scheduler.NewRepairScheduler(p, h.deps.FSM, nil, nil, scheduler.SchedulerConfig{ReplicationFactor: 2})
	h.deps.Watcher = watcher.NewNodeWatcher(h.deps.FSM, p, nil, watcher.WatcherConfig{})
	h.deps.Reconciler = reconcile.NewReconciler(h.deps.FSM, p, h.deps.Scheduler, 2)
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

func TestHeartbeat_AppliesIncrementalReport(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x") // ck-x on node-a only

	resp, err := h.Heartbeat(context.Background(), &pb.HeartbeatRequest{
		NodeId: "node-b", AddedChunkIds: []string{"ck-x", "orphan"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"orphan"}, resp.GetDeleteChunkIds())
	assert.Equal(t, []string{"node-a", "node-b"}, replicasOf(t, h, "ck-x"), "under-replicated copy adopted")

	_, err = h.Heartbeat(context.Background(), &pb.HeartbeatRequest{NodeId: "node-a", RemovedChunkIds: []string{"ck-x"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"node-b"}, replicasOf(t, h, "ck-x"))
}

func TestHeartbeat_AppliesFullReport(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x")
	ctx := context.Background()

	// A report taken before the commit keeps the chunk...
	before := time.Now().Add(-time.Hour).UnixMilli()
	_, err := h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a", FullReport: true, ReportTimeUnixMs: before})
	require.NoError(t, err)
	assert.Equal(t, []string{"node-a"}, replicasOf(t, h, "ck-x"))

	// ...one taken after it evicts the missing replica (the report time has
	// millisecond precision, so step past the commit).
	after := time.Now().Add(time.Second).UnixMilli()
	resp, err := h.Heartbeat(ctx, &pb.HeartbeatRequest{
		NodeId: "node-a", FullReport: true, AllChunkIds: []string{"orphan"}, ReportTimeUnixMs: after,
	})
	require.NoError(t, err)
	assert.Empty(t, replicasOf(t, h, "ck-x"))
	assert.Equal(t, []string{"orphan"}, resp.GetDeleteChunkIds())
}

func TestHeartbeat_MergesAndCapsDeletes(t *testing.T) {
	h := newReconcilingHandler(t)
	ctx := context.Background()
	_, err := h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: createCompleteFile(t, h, "x")})
	require.NoError(t, err)

	resp, err := h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a", AddedChunkIds: []string{"ck-x", "o1"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ck-x", "o1"}, resp.GetDeleteChunkIds(), "deduplicated")

	h.deps.DeleteBatchLimit = 2
	resp, err = h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a", AddedChunkIds: []string{"o1", "o2"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"ck-x", "o1"}, resp.GetDeleteChunkIds(), "capped at DeleteBatchLimit")
}

func TestHeartbeat_RequestsFullReportAfterReviveFromDead(t *testing.T) {
	h := newReconcilingHandler(t)
	ctx := context.Background()
	propose := func(typ fsm.MetadataCmdType, payload any) {
		require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, typ, payload)))
	}

	propose(fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{NodeID: "node-a", UpdatedAt: time.Now()})
	resp, err := h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a"})
	require.NoError(t, err)
	assert.False(t, resp.GetRequestFullReport(), "a suspect node's replicas were never evicted")

	propose(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "node-a", UpdatedAt: time.Now()})
	resp, err = h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a"})
	require.NoError(t, err)
	assert.True(t, resp.GetRequestFullReport())
	node, err := h.deps.FSM.GetNode("node-a")
	require.NoError(t, err)
	assert.Equal(t, fsm.NodeStatusAlive, node.Status)

	resp, err = h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a"})
	require.NoError(t, err)
	assert.False(t, resp.GetRequestFullReport())
}

func TestRegisterNode_ReportDeletesGoOutOnNextHeartbeat(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x")
	ctx := context.Background()

	// node-a restarts having lost ck-x and kept an orphan.
	_, err := h.RegisterNode(ctx, &pb.RegisterNodeRequest{
		NodeId: "node-a", Address: "10.0.0.1:4000", ChunkIds: []string{"orphan"},
	})
	require.NoError(t, err)
	assert.Empty(t, replicasOf(t, h, "ck-x"), "the lost replica is evicted at registration")

	resp, err := h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a"})
	require.NoError(t, err)
	assert.Equal(t, []string{"orphan"}, resp.GetDeleteChunkIds())

	resp, err = h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-a"})
	require.NoError(t, err)
	assert.Empty(t, resp.GetDeleteChunkIds(), "sent once")
}

func TestRegisterNode_PendingDeleteIsRecheckedAgainstCurrentState(t *testing.T) {
	h := newReconcilingHandler(t)
	createCompleteFile(t, h, "x") // ck-x on node-a
	ctx := context.Background()
	add := func(nodeID string) {
		require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdAddChunkReplica,
			fsm.CommandAddChunkReplica{ChunkID: "ck-x", NodeID: nodeID})))
	}
	add("node-b")

	// node-c registers with a surplus copy of ck-x (already at RF 2)...
	_, err := h.RegisterNode(ctx, &pb.RegisterNodeRequest{NodeId: "node-c", Address: "10.0.0.3:4000", ChunkIds: []string{"ck-x"}})
	require.NoError(t, err)
	// ...but before its next heartbeat node-b loses its copy.
	_, err = h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-b", RemovedChunkIds: []string{"ck-x"}})
	require.NoError(t, err)

	resp, err := h.Heartbeat(ctx, &pb.HeartbeatRequest{NodeId: "node-c"})
	require.NoError(t, err)
	assert.Empty(t, resp.GetDeleteChunkIds(), "the copy is needed now")
	assert.Equal(t, []string{"node-a", "node-c"}, replicasOf(t, h, "ck-x"))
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
		DeleteSource: true,
		SourceNodeID: "node-src",
		TargetNodeID: "node-dst",
	}

	ins := buildRepairInstructions(m, []fsm.RepairJob{job}, logging.NewCLogger())
	require.Len(t, ins, 1)
	assert.Equal(t, "job-1", ins[0].GetJobId())
	assert.Equal(t, "chunk-1", ins[0].GetChunkId())
	assert.Equal(t, "node-src", ins[0].GetSourceNodeId())
	assert.Equal(t, "10.0.0.1:4000", ins[0].GetSourceAddr())
	assert.Equal(t, "node-dst", ins[0].GetTargetNodeId())
	assert.Equal(t, "10.0.0.2:4000", ins[0].GetTargetAddr())
	assert.True(t, ins[0].GetDeleteSource())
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
