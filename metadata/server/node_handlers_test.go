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
