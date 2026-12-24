package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/leadership"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newSingleNodeHandler starts a one-node in-memory raft cluster backed by a
// real FSM and returns a handler wired to it. The node is the leader by the
// time this returns.
func newSingleNodeHandler(t *testing.T) *MetadataServiceHandler {
	t.Helper()

	logger := logging.NewCLogger()
	m := fsm.NewEmptyMetadataFsm(logger)

	cfg := raft.DefaultConfig()
	cfg.LocalID = "node-1"
	cfg.HeartbeatTimeout = 50 * time.Millisecond
	cfg.ElectionTimeout = 50 * time.Millisecond
	cfg.LeaderLeaseTimeout = 50 * time.Millisecond
	cfg.CommitTimeout = 5 * time.Millisecond

	addr, trans := raft.NewInmemTransport("")
	r, err := raft.NewRaft(cfg, m, raft.NewInmemStore(), raft.NewInmemStore(),
		raft.NewInmemSnapshotStore(), trans)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Shutdown().Error() })

	require.NoError(t, r.BootstrapCluster(raft.Configuration{
		Servers: []raft.Server{{ID: cfg.LocalID, Address: addr}},
	}).Error())

	require.Eventually(t, func() bool { return r.State() == raft.Leader },
		5*time.Second, 10*time.Millisecond, "single node never became leader")

	return NewMetadataServiceHandler(&HandlerDeps{
		Raft:              r,
		FSM:               m,
		Ready:             leadership.NewReadiness(r, time.Second),
		TargetPlacement:   placement.MostFreeSpaceStrategy{},
		Logger:            logger,
		ReplicationFactor: 1,
		MinWriteReplicas:  1,
	})
}

func registerNode(t *testing.T, h *MetadataServiceHandler, id, addr string) {
	t.Helper()
	require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID: id, Address: addr, FreeSpace: 1 << 40, CreatedAt: time.Now(),
	})))
}

func mustCommand(t *testing.T, typ fsm.MetadataCmdType, payload any) fsm.MetadataCommand {
	t.Helper()
	cmd, err := newCommand(typ, payload)
	require.NoError(t, err)
	return cmd
}

// createCompleteFile drives a one-chunk file through create, chunk commit
// and file commit via the handlers.
func createCompleteFile(t *testing.T, h *MetadataServiceHandler, name string) string {
	t.Helper()
	ctx := context.Background()
	const chunkSize = 64 * 1024
	fileID := "id-" + name
	chunkID := "ck-" + name

	_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
		FileId: fileID, FileName: name, FileSize: 10, ChunkSize: chunkSize, ChunkIds: []string{chunkID},
	})
	require.NoError(t, err)
	_, err = h.CommitChunk(ctx, &pb.CommitChunkRequest{
		ChunkId: chunkID, FileId: fileID, ConfirmedNodes: []string{"node-a"},
		Checksum: []byte{1}, Size: 10,
	})
	require.NoError(t, err)
	_, err = h.CommitFile(ctx, &pb.CommitFileRequest{FileId: fileID, FileSize: 10, Checksum: []byte{2}})
	require.NoError(t, err)
	return fileID
}

func TestListFiles_PrefixHonoured(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	for _, n := range []string{"docs/a", "docs/b", "pics/c"} {
		createCompleteFile(t, h, n)
	}

	resp, err := h.ListFiles(context.Background(), &pb.ListFilesRequest{Prefix: "docs/"})
	require.NoError(t, err)
	require.Len(t, resp.Files, 2)
	assert.Equal(t, "docs/a", resp.Files[0].FileName)
	assert.Equal(t, "docs/b", resp.Files[1].FileName)
	assert.Empty(t, resp.NextPageToken)

	resp, err = h.ListFiles(context.Background(), &pb.ListFilesRequest{Prefix: "nothing"})
	require.NoError(t, err)
	assert.Empty(t, resp.Files)
}

func TestListFiles_Pagination(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	for i := 0; i < 5; i++ {
		createCompleteFile(t, h, fmt.Sprintf("f%d", i))
	}

	var names []string
	token := ""
	for pages := 0; pages < 10; pages++ {
		resp, err := h.ListFiles(context.Background(), &pb.ListFilesRequest{PageSize: 2, PageToken: token})
		require.NoError(t, err)
		assert.LessOrEqual(t, len(resp.Files), 2)
		for _, f := range resp.Files {
			names = append(names, f.FileName)
		}
		token = resp.NextPageToken
		if token == "" {
			break
		}
	}
	assert.Equal(t, []string{"f0", "f1", "f2", "f3", "f4"}, names)
}

func TestListFiles_OmitsUncommittedFiles(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	_, err := h.CreateFile(context.Background(), &pb.CreateFileRequest{
		FileId: "id-x", FileName: "x", FileSize: 1, ChunkSize: 64 * 1024, ChunkIds: []string{"ck-x"},
	})
	require.NoError(t, err)

	resp, err := h.ListFiles(context.Background(), &pb.ListFilesRequest{})
	require.NoError(t, err)
	assert.Empty(t, resp.Files)
}

func TestStatFile_NotFound(t *testing.T) {
	h := newSingleNodeHandler(t)

	_, err := h.StatFile(context.Background(), &pb.StatFileRequest{FileName: "missing"})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestStatFile_ReturnsFileAndChunks(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	createCompleteFile(t, h, "report.pdf")

	resp, err := h.StatFile(context.Background(), &pb.StatFileRequest{FileName: "report.pdf"})
	require.NoError(t, err)
	assert.Equal(t, "id-report.pdf", resp.File.FileId)
	require.Len(t, resp.Chunks, 1)
	assert.Equal(t, int64(10), resp.Chunks[0].Size)
	assert.Equal(t, []string{"10.0.0.1:4000"}, resp.Chunks[0].Replicas)
}

func TestStatFile_ListsOnlyServingReplicas(t *testing.T) {
	h := newSingleNodeHandler(t)
	ctx := context.Background()
	for _, id := range []string{"alive", "draining", "dead"} {
		registerNode(t, h, id, id+":4000")
	}
	_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
		FileId: "f", FileName: "f", FileSize: 10, ChunkSize: 64 * 1024, ChunkIds: []string{"ck"},
	})
	require.NoError(t, err)
	_, err = h.CommitChunk(ctx, &pb.CommitChunkRequest{
		ChunkId: "ck", FileId: "f", ConfirmedNodes: []string{"alive", "draining", "dead"},
		Checksum: []byte{1}, Size: 10,
	})
	require.NoError(t, err)
	_, err = h.CommitFile(ctx, &pb.CommitFileRequest{FileId: "f", FileSize: 10, Checksum: []byte{2}})
	require.NoError(t, err)
	require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdDeregisterNode,
		fsm.CommandDeregisterNode{NodeID: "draining", UpdatedAt: time.Now()})))
	require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdMarkNodeDead,
		fsm.CommandMarkNodeDead{NodeID: "dead", UpdatedAt: time.Now()})))

	resp, err := h.StatFile(ctx, &pb.StatFileRequest{FileName: "f"})
	require.NoError(t, err)
	require.Len(t, resp.Chunks, 1)
	assert.Equal(t, []string{"alive:4000"}, resp.Chunks[0].Replicas)
}

func TestStatFile_NotFoundWhileCreatingOrAfterDelete(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()

	_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
		FileId: "id-p", FileName: "p", FileSize: 1, ChunkSize: 64 * 1024, ChunkIds: []string{"ck-p"},
	})
	require.NoError(t, err)
	_, err = h.StatFile(ctx, &pb.StatFileRequest{FileName: "p"})
	assert.Equal(t, codes.NotFound, status.Code(err), "creating file must not be visible")

	id := createCompleteFile(t, h, "q")
	_, err = h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: id})
	require.NoError(t, err)
	_, err = h.StatFile(ctx, &pb.StatFileRequest{FileName: "q"})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestCreateFile_DuplicateNameIsAlreadyExists(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	createCompleteFile(t, h, "dup")

	_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
		FileId: "other-id", FileName: "dup", FileSize: 1, ChunkSize: 64 * 1024, ChunkIds: []string{"other-ck"},
	})
	require.Error(t, err)
	assert.Equal(t, codes.AlreadyExists, status.Code(err))

	// After deleting the original the name is reusable.
	_, err = h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: "id-dup"})
	require.NoError(t, err)
	_, err = h.CreateFile(ctx, &pb.CreateFileRequest{
		FileId: "other-id", FileName: "dup", FileSize: 1, ChunkSize: 64 * 1024, ChunkIds: []string{"other-ck"},
	})
	require.NoError(t, err)
}

func TestCreateFile_ChunkCountMismatchIsInvalidArgument(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	const cs = 64 * 1024

	cases := []struct {
		name string
		size int64
		ids  []string
	}{
		{"too few chunks", 2*cs + 1, []string{"a", "b"}},
		{"too many chunks", cs, []string{"a", "b"}},
		{"empty file with no chunk", 0, nil},
		{"empty file with two chunks", 0, []string{"a", "b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
				FileId: "id-" + tc.name, FileName: tc.name, FileSize: tc.size, ChunkSize: cs, ChunkIds: tc.ids,
			})
			require.Error(t, err)
			assert.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}

	// Boundary sizes that must be accepted.
	for i, tc := range []struct {
		size int64
		n    int
	}{{0, 1}, {1, 1}, {cs, 1}, {cs + 1, 2}, {2 * cs, 2}} {
		ids := make([]string, tc.n)
		for j := range ids {
			ids[j] = fmt.Sprintf("ok-%d-%d", i, j)
		}
		_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
			FileId: fmt.Sprintf("ok-id-%d", i), FileName: fmt.Sprintf("ok-%d", i),
			FileSize: tc.size, ChunkSize: cs, ChunkIds: ids,
		})
		require.NoError(t, err, "size %d with %d chunks", tc.size, tc.n)
	}
}

func TestVerifyLeader_FailureMatchesLeaderRedirect(t *testing.T) {
	h := newSingleNodeHandler(t)
	require.NoError(t, h.verifyLeader(context.Background()))

	// Adding an unreachable voter takes effect immediately, so the leader
	// loses its quorum: it cannot confirm leadership and steps down once its
	// lease expires. The config change itself never commits, so its future
	// is deliberately not awaited.
	_ = h.deps.Raft.AddVoter("ghost", "ghost-addr", 0, 0)

	err := h.verifyLeader(context.Background())
	require.Error(t, err)
	assert.Equal(t, status.Code(h.leaderRedirect(context.Background())), status.Code(err),
		"must be the same error as leaderRedirect")
}

func TestCreateFile_DuplicateChunkIDsIsInvalidArgument(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	const cs = 64 * 1024

	_, err := h.CreateFile(context.Background(), &pb.CreateFileRequest{
		FileId: "id-dup-ck", FileName: "dup-ck", FileSize: 2 * cs, ChunkSize: cs, ChunkIds: []string{"same", "same"},
	})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestCommitChunk_RuleViolationCodes(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
		FileId: "id-c", FileName: "c", FileSize: 10, ChunkSize: 64 * 1024, ChunkIds: []string{"ck-c"},
	})
	require.NoError(t, err)
	commit := func(chunkID, fileID string, sum []byte) error {
		_, err := h.CommitChunk(ctx, &pb.CommitChunkRequest{
			ChunkId: chunkID, FileId: fileID, ConfirmedNodes: []string{"node-a"}, Checksum: sum, Size: 10,
		})
		return err
	}

	assert.Equal(t, codes.NotFound, status.Code(commit("ghost", "id-c", []byte{1})), "unknown chunk")
	assert.Equal(t, codes.InvalidArgument, status.Code(commit("ck-c", "other-file", []byte{1})), "wrong file")
	require.NoError(t, commit("ck-c", "id-c", []byte{1}))
	require.NoError(t, commit("ck-c", "id-c", []byte{1}), "a same-checksum retry is idempotent")
	assert.Equal(t, codes.AlreadyExists, status.Code(commit("ck-c", "id-c", []byte{2})), "checksum conflict")
}

func TestCommitFile_RuleViolationCodes(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	_, err := h.CreateFile(ctx, &pb.CreateFileRequest{
		FileId: "id-f", FileName: "f", FileSize: 10, ChunkSize: 64 * 1024, ChunkIds: []string{"ck-f"},
	})
	require.NoError(t, err)
	commit := func(size int64) error {
		_, err := h.CommitFile(ctx, &pb.CommitFileRequest{FileId: "id-f", FileSize: size})
		return err
	}

	assert.Equal(t, codes.Aborted, status.Code(commit(10)), "chunks not yet committed")
	assert.Equal(t, codes.InvalidArgument, status.Code(commit(11)), "size mismatch")

	_, err = h.CommitChunk(ctx, &pb.CommitChunkRequest{
		ChunkId: "ck-f", FileId: "id-f", ConfirmedNodes: []string{"node-a"}, Checksum: []byte{1}, Size: 10,
	})
	require.NoError(t, err)
	require.NoError(t, commit(10))
	require.NoError(t, commit(10), "a repeated commit is an idempotent no-op")
	assert.Equal(t, codes.AlreadyExists, status.Code(commit(11)), "complete with a different size")

	_, err = h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: "id-f"})
	require.NoError(t, err)
	assert.Equal(t, codes.NotFound, status.Code(commit(10)), "deleted file")
}

func TestCommitChunk_DeletedFileIsNotFound(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	id := createCompleteFile(t, h, "gone")
	_, err := h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: id})
	require.NoError(t, err)

	// A retried commit after the delete must not be Aborted (clients retry that).
	_, err = h.CommitChunk(ctx, &pb.CommitChunkRequest{
		ChunkId: "ck-gone", FileId: id, ConfirmedNodes: []string{"node-a"}, Checksum: []byte{1}, Size: 10,
	})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestDeleteFile_IsIdempotent(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	id := createCompleteFile(t, h, "twice")

	for i := range 2 {
		resp, err := h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: id})
		require.NoError(t, err, "delete #%d: a retried delete succeeds", i+1)
		assert.True(t, resp.GetSuccess())
	}
	_, err := h.GetFile(ctx, &pb.GetFileRequest{FileId: id})
	assert.Equal(t, codes.NotFound, status.Code(err))

	// A purged record cannot be told apart from an ID that never existed.
	resp, err := h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: "never-existed"})
	require.NoError(t, err)
	assert.True(t, resp.GetSuccess())
}

func TestDeleteFile_UnknownIDProposesAndSucceeds(t *testing.T) {
	h := newSingleNodeHandler(t)
	before := h.deps.Raft.LastIndex()

	resp, err := h.DeleteFile(context.Background(), &pb.DeleteFileRequest{FileId: "never-existed"})
	require.NoError(t, err)
	assert.True(t, resp.GetSuccess())
	assert.Greater(t, h.deps.Raft.LastIndex(), before,
		"the delete is proposed, not answered from a local read")
}

func TestDeleteFile_TwiceSucceeds(t *testing.T) {
	h := newSingleNodeHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	ctx := context.Background()
	id := createCompleteFile(t, h, "again")

	for i := range 2 {
		resp, err := h.DeleteFile(ctx, &pb.DeleteFileRequest{FileId: id})
		require.NoError(t, err, "delete #%d", i+1)
		assert.True(t, resp.GetSuccess())
	}
	file, err := h.deps.FSM.GetFile(id)
	require.NoError(t, err)
	assert.Equal(t, fsm.FileStatusDeleted, file.Status)
}

// newQuorumHandler is newSingleNodeHandler with replication factor rf and
// write quorum w.
func newQuorumHandler(t *testing.T, rf, w int) *MetadataServiceHandler {
	t.Helper()
	h := newSingleNodeHandler(t)
	h.deps.ReplicationFactor = rf
	h.deps.MinWriteReplicas = w
	return h
}

func TestCreateFile_PartialPlacementAtLeastW(t *testing.T) {
	h := newQuorumHandler(t, 3, 2)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	registerNode(t, h, "node-b", "10.0.0.2:4000")
	const cs = 64 * 1024

	resp, err := h.CreateFile(context.Background(), &pb.CreateFileRequest{
		FileId: "id-p", FileName: "p", FileSize: 2 * cs, ChunkSize: cs, ChunkIds: []string{"ck-p1", "ck-p2"},
	})

	require.NoError(t, err)
	assert.EqualValues(t, 2, resp.MinWriteReplicas)
	assert.EqualValues(t, 3, resp.ReplicationFactor)
	require.Len(t, resp.Placements, 2)
	for _, p := range resp.Placements {
		ids := []string{p.Primary.NodeId}
		for _, r := range p.Replicas {
			ids = append(ids, r.NodeId)
		}
		assert.ElementsMatch(t, []string{"node-a", "node-b"}, ids, "chunk %s", p.ChunkId)
	}
}

func TestCreateFile_BelowWResourceExhausted(t *testing.T) {
	h := newQuorumHandler(t, 3, 2)
	registerNode(t, h, "node-a", "10.0.0.1:4000")

	_, err := h.CreateFile(context.Background(), &pb.CreateFileRequest{
		FileId: "id-w", FileName: "w", FileSize: 10, ChunkSize: 64 * 1024, ChunkIds: []string{"ck-w"},
	})

	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	assert.ErrorContains(t, err, "have 1")
	assert.ErrorContains(t, err, "need 2")
	_, getErr := h.deps.FSM.GetFile("id-w")
	assert.ErrorIs(t, getErr, fsm.ErrFileNotFound, "no file is created")
}
