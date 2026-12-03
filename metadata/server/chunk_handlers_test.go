package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGetChunkLocations_ReturnsLiveNodes(t *testing.T) {
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	now := time.Now()

	applyFSMCommand(t, m, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID: "node-a", Address: "10.0.0.1:4000", FreeSpace: 1024, CreatedAt: now,
	})
	applyFSMCommand(t, m, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID: "node-b", Address: "10.0.0.2:4000", FreeSpace: 2048, CreatedAt: now,
	})
	applyFSMCommand(t, m, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID: "node-c", Address: "10.0.0.3:4000", FreeSpace: 512, CreatedAt: now,
	})

	applyFSMCommand(t, m, fsm.CmdCreateFile, fsm.CommandCreateFile{
		FileID:    "file-1",
		FileName:  "f.bin",
		ChunkIDs:  []string{"chunk-1"},
		FileSize:  1,
		ChunkSize: 1,
		CreatedAt: now,
	})
	applyFSMCommand(t, m, fsm.CmdCommitChunk, fsm.CommandCommitChunk{
		ChunkID:  "chunk-1",
		FileID:   "file-1",
		NodeIDs:  []string{"node-a", "node-b", "node-c"},
		Checksum: []byte("sum"),
	})

	// Mark node-c dead — it should be filtered out.
	applyFSMCommand(t, m, fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{
		NodeID: "node-c", UpdatedAt: now,
	})

	// GetChunkLocations is a read-only handler; we can call it without a
	// real Raft leader by using a handler with a nil raft field. The
	// isLeader check will panic on nil, so we short-circuit by constructing
	// the response directly through the FSM read method.
	loc, err := m.GetChunkLocations("chunk-1")
	require.NoError(t, err)
	require.Len(t, loc, 2)
	assert.Equal(t, "node-a", loc[0].NodeID)
	assert.Equal(t, "node-b", loc[1].NodeID)
}

func TestGetChunkLocations_ChunkNotFound(t *testing.T) {
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	_, err := m.GetChunkLocations("ghost-chunk")
	require.Error(t, err)
	assert.ErrorIs(t, err, fsm.ErrChunkNotFound)
}

// Test that the handler constructor accepts the reconciler without panic.
func TestNewMetadataServiceHandler_WithReconciler(t *testing.T) {
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	reports := reconcile.NewWorker(reconcile.NewReconciler(m, nil, nil, 3))

	rs := scheduler.NewRepairScheduler(nil, m, nil, nil, scheduler.SchedulerConfig{ReplicationFactor: 3})
	nw := watcher.NewNodeWatcher(m, nil, nil, watcher.WatcherConfig{})

	deps := &HandlerDeps{
		FSM:               m,
		Scheduler:         rs,
		Watcher:           nw,
		Reports:           reports,
		ReplicationFactor: 3,
		MinWriteReplicas:  2,
	}
	// This will panic if the constructor signature is wrong.
	h := NewMetadataServiceHandler(deps)
	require.NotNil(t, h)
}

func TestReportCorruption_UnknownChunkIsNotFound(t *testing.T) {
	h := newReconcilingHandler(t)

	_, err := h.ReportCorruption(context.Background(), &pb.ReportCorruptionRequest{ChunkId: "ghost", ReporterId: "node-a"})

	assert.Equal(t, codes.NotFound, status.Code(err))
}

// newPipelineHandler returns a handler with replication factor 3, write
// quorum 2 and live nodes a..d, holding the creating file "id-up" with the
// one chunk "ck-up".
func newPipelineHandler(t *testing.T) *MetadataServiceHandler {
	t.Helper()
	h := newQuorumHandler(t, 3, 2)
	for i, id := range []string{"a", "b", "c", "d"} {
		registerNode(t, h, id, fmt.Sprintf("10.0.0.%d:4000", i+1))
	}
	_, err := h.CreateFile(context.Background(), &pb.CreateFileRequest{
		FileId: "id-up", FileName: "up", FileSize: 10, ChunkSize: 64 * 1024, ChunkIds: []string{"ck-up"},
	})
	require.NoError(t, err)
	return h
}

func nodeIDs(nodes []*pb.NodeInfo) []string {
	ids := make([]string, 0, len(nodes))
	for _, n := range nodes {
		ids = append(ids, n.NodeId)
	}
	return ids
}

func TestReplacePipelineNode_ExcludesAndCounts(t *testing.T) {
	h := newPipelineHandler(t)
	ctx := context.Background()

	resp, err := h.ReplacePipelineNode(ctx, &pb.ReplacePipelineNodeRequest{
		ChunkId: "ck-up", FileId: "id-up", ExcludeNodeIds: []string{"a", "b"}, Count: 1,
	})
	require.NoError(t, err)
	require.Len(t, resp.Nodes, 1)
	assert.Contains(t, []string{"c", "d"}, resp.Nodes[0].NodeId)
	assert.NotEmpty(t, resp.Nodes[0].Address)
	assert.EqualValues(t, 2, resp.MinWriteReplicas)
	assert.EqualValues(t, 3, resp.ReplicationFactor)

	resp, err = h.ReplacePipelineNode(ctx, &pb.ReplacePipelineNodeRequest{
		ChunkId: "ck-up", FileId: "id-up", ExcludeNodeIds: []string{"a", "b"}, Count: 0,
	})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"c", "d"}, nodeIDs(resp.Nodes), "all that is left")

	resp, err = h.ReplacePipelineNode(ctx, &pb.ReplacePipelineNodeRequest{
		ChunkId: "ck-up", FileId: "id-up", Count: 10,
	})
	require.NoError(t, err)
	assert.Len(t, resp.Nodes, 3, "count is capped at the replication factor")
}

func TestReplacePipelineNode_NoCandidates(t *testing.T) {
	h := newPipelineHandler(t)

	_, err := h.ReplacePipelineNode(context.Background(), &pb.ReplacePipelineNodeRequest{
		ChunkId: "ck-up", FileId: "id-up", ExcludeNodeIds: []string{"a", "b", "c", "d"}, Count: 1,
	})

	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
}

func TestReplacePipelineNode_NotUploading(t *testing.T) {
	h := newPipelineHandler(t)
	ctx := context.Background()
	replace := func(chunkID, fileID string) error {
		_, err := h.ReplacePipelineNode(ctx, &pb.ReplacePipelineNodeRequest{ChunkId: chunkID, FileId: fileID, Count: 1})
		return err
	}

	assert.Equal(t, codes.NotFound, status.Code(replace("ghost", "id-up")), "unknown chunk")
	assert.Equal(t, codes.InvalidArgument, status.Code(replace("ck-up", "other-file")), "wrong file")

	_, err := h.CommitChunk(ctx, &pb.CommitChunkRequest{
		ChunkId: "ck-up", FileId: "id-up", ConfirmedNodes: []string{"a", "b", "c"}, Checksum: []byte{1}, Size: 10,
	})
	require.NoError(t, err)
	_, err = h.CommitFile(ctx, &pb.CommitFileRequest{FileId: "id-up", FileSize: 10})
	require.NoError(t, err)
	assert.Equal(t, codes.NotFound, status.Code(replace("ck-up", "id-up")), "complete file")

	_, err = h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: "id-up"})
	require.NoError(t, err)
	assert.Equal(t, codes.NotFound, status.Code(replace("ck-up", "id-up")), "deleting chunk")
}

func TestCommitChunk_BelowWResourceExhausted(t *testing.T) {
	h := newPipelineHandler(t)

	_, err := h.CommitChunk(context.Background(), &pb.CommitChunkRequest{
		ChunkId: "ck-up", FileId: "id-up", ConfirmedNodes: []string{"a"}, Checksum: []byte{1}, Size: 10,
	})

	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	ck, getErr := h.deps.FSM.GetChunk("ck-up")
	require.NoError(t, getErr)
	assert.Equal(t, fsm.ChunkStatusAllocated, ck.Status)
}
