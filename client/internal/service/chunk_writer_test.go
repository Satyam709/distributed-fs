package service

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/client/internal/chunker"
	"github.com/satyam709/distributed-fs/client/internal/manifest"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	n1 = metadataclient.Node{ID: "n1", Addr: "n1:4000"}
	n2 = metadataclient.Node{ID: "n2", Addr: "n2:4000"}
	n3 = metadataclient.Node{ID: "n3", Addr: "n3:4000"}
	n4 = metadataclient.Node{ID: "n4", Addr: "n4:4000"}
)

const (
	testFileID  = "file-1"
	testChunkID = "chunk-1"
)

var testChunkData = []byte("pipelined chunk payload")

// newWriterHarness returns an UploadService over fresh metadata and storage
// mocks.
func newWriterHarness(t *testing.T) (*UploadService, *metadataclient.MockClient, *storageclient.MockClient) {
	t.Helper()
	cfg := testConfig(t)
	meta := metadataclient.NewMockClient()
	storage := storageclient.NewMockClient()
	return NewUploadService(cfg, meta, storage, manifest.NewManager(cfg.ManifestDir)), meta, storage
}

func testDescriptor() chunker.ChunkDescriptor {
	return chunker.ChunkDescriptor{ChunkID: testChunkID, FileID: testFileID, Size: int64(len(testChunkData))}
}

func testPlan(chain ...metadataclient.Node) chunkPlan {
	return chunkPlan{Chain: chain, MinWrite: 2, RF: 3}
}

func testSHA() []byte {
	sum := sha256.Sum256(testChunkData)
	return sum[:]
}

func failOnce(code pb.WriteStatus) storageclient.FailSpec {
	return storageclient.FailSpec{Code: code, Times: 1}
}

func TestUploadChunk_HappyPath(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	before := uint64(time.Now().UnixNano())

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3))
	require.NoError(t, err)

	require.Len(t, storage.WriteCalls, 1)
	call := storage.WriteCalls[0]
	assert.Equal(t, []metadataclient.Node{n1, n2, n3}, call.Chain)
	assert.GreaterOrEqual(t, call.Header.Generation, before, "the generation is clock based (R14)")
	assert.Equal(t, testChunkID, call.Header.ChunkID)
	assert.Equal(t, testFileID, call.Header.FileID)
	assert.Equal(t, int64(len(testChunkData)), call.Header.Size)
	assert.Equal(t, testSHA(), call.Header.SHA256)

	require.Len(t, meta.CommitChunkCalls, 1)
	commit := meta.CommitChunkCalls[0]
	assert.Equal(t, []string{"n1", "n2", "n3"}, commit.NodeIDs)
	assert.Equal(t, testChunkID, commit.ChunkID)
	assert.Equal(t, testFileID, commit.FileID)
	assert.Equal(t, testSHA(), commit.SHA256)
	assert.Equal(t, int64(len(testChunkData)), commit.Size)
	assert.Empty(t, meta.ReplacePipelineNodeCalls, "a full chain needs no replacement")
}

func TestUploadChunk_MidStreamFailureReplaces(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	storage.FailNode["n2"] = failOnce(pb.WriteStatus_WRITE_STATUS_UNREACHABLE)
	meta.ReplacementNodes = []metadataclient.Node{n4}

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3))
	require.NoError(t, err)

	require.Len(t, meta.ReplacePipelineNodeCalls, 1)
	rep := meta.ReplacePipelineNodeCalls[0]
	assert.ElementsMatch(t, []string{"n1", "n2", "n3"}, rep.Exclude)
	assert.Equal(t, 1, rep.Count)
	assert.Equal(t, testChunkID, rep.ChunkID)
	assert.Equal(t, testFileID, rep.FileID)

	require.Len(t, storage.WriteCalls, 2)
	assert.Greater(t, storage.WriteCalls[1].Header.Generation, storage.WriteCalls[0].Header.Generation,
		"every run carries a higher generation")
	assert.Equal(t, []metadataclient.Node{n1, n3, n4}, storage.WriteCalls[1].Chain)

	require.Len(t, meta.CommitChunkCalls, 1)
	assert.Equal(t, []string{"n1", "n3", "n4"}, meta.CommitChunkCalls[0].NodeIDs)
}

func TestUploadChunk_NoReplacementCommitsW(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	storage.FailNode["n2"] = failOnce(pb.WriteStatus_WRITE_STATUS_UNREACHABLE)
	meta.ReplacePipelineNodeErrs = []error{status.Error(codes.ResourceExhausted, "no storage node available")}

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3))
	require.NoError(t, err)

	require.Len(t, meta.ReplacePipelineNodeCalls, 1)
	require.Len(t, storage.WriteCalls, 2)
	assert.Equal(t, []metadataclient.Node{n1, n3}, storage.WriteCalls[1].Chain)
	require.Len(t, meta.CommitChunkCalls, 1)
	assert.Equal(t, []string{"n1", "n3"}, meta.CommitChunkCalls[0].NodeIDs)
}

func TestUploadChunk_BelowWFails(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	permanent := storageclient.FailSpec{Code: pb.WriteStatus_WRITE_STATUS_UNREACHABLE, Times: 1000}
	storage.FailNode["n2"] = permanent
	storage.FailNode["n3"] = permanent

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3))
	require.ErrorIs(t, err, ErrInsufficientReplicas)
	assert.Empty(t, meta.CommitChunkCalls, "a chunk below W is never committed")
}

func TestUploadChunk_PartialFinalCommitsConfirmed(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	storage.FailNode["n3"] = failOnce(pb.WriteStatus_WRITE_STATUS_CHECKSUM_MISMATCH)

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3))
	require.NoError(t, err)

	assert.Len(t, storage.WriteCalls, 1, "W confirmed nodes commit without a rerun")
	require.Len(t, meta.CommitChunkCalls, 1)
	assert.Equal(t, []string{"n1", "n2"}, meta.CommitChunkCalls[0].NodeIDs)
}

// Review Focus 4: CommitChunk was applied but the client saw an error. The
// rerun and the second commit must both succeed.
func TestUploadChunk_CommitRetryIdempotent(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	meta.CommitChunkErrs = []error{status.Error(codes.ResourceExhausted, "too few replicas")}
	meta.CommitChunkApplyBeforeErr = true

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3))
	require.NoError(t, err)

	require.Len(t, storage.WriteCalls, 2)
	assert.Greater(t, storage.WriteCalls[1].Header.Generation, storage.WriteCalls[0].Header.Generation,
		"the rerun carries a higher generation")
	assert.Equal(t, []metadataclient.Node{n1, n2, n3}, storage.WriteCalls[1].Chain)
	require.Len(t, meta.CommitChunkCalls, 2)
	assert.Equal(t, meta.CommitChunkCalls[0], meta.CommitChunkCalls[1], "the rerun commits the same chunk again")
	assert.Equal(t, []string{"n1", "n2", "n3"}, meta.CommittedChunks[testChunkID].NodeIDs)
}

func TestUploadChunk_ExpiredUpload(t *testing.T) {
	svc, meta, _ := newWriterHarness(t)
	meta.CommitChunkErrs = []error{status.Error(codes.NotFound, "file is not being uploaded")}

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3))
	require.ErrorIs(t, err, ErrUploadExpired)
	assert.Len(t, meta.CommitChunkCalls, 1)
}

func TestUploadChunk_ReplaceNotFoundExpires(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	meta.ReplacePipelineNodeErrs = []error{status.Error(codes.NotFound, "file is not being uploaded")}

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2))
	require.ErrorIs(t, err, ErrUploadExpired)
	assert.Empty(t, storage.WriteCalls)
}

// Review Focus 3: a placement naming a node twice must never reach the
// pipeline, which rejects duplicate chains.
func TestUploadChunk_DedupsChain(t *testing.T) {
	svc, meta, storage := newWriterHarness(t)
	meta.ReplacementNodes = []metadataclient.Node{n3}

	err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n1, n2))
	require.NoError(t, err)

	require.Len(t, meta.ReplacePipelineNodeCalls, 1)
	assert.ElementsMatch(t, []string{"n1", "n2"}, meta.ReplacePipelineNodeCalls[0].Exclude)
	assert.Equal(t, 1, meta.ReplacePipelineNodeCalls[0].Count)
	require.Len(t, storage.WriteCalls, 1)
	assert.Equal(t, []metadataclient.Node{n1, n2, n3}, storage.WriteCalls[0].Chain)
	require.Len(t, meta.CommitChunkCalls, 1)
	assert.Equal(t, []string{"n1", "n2", "n3"}, meta.CommitChunkCalls[0].NodeIDs)
}

// R9: a plan with an unknown quorum must never reach the write loop, where
// a zero W would commit a chunk no node confirmed.
func TestUploadChunk_RejectsUnknownQuorum(t *testing.T) {
	for name, p := range map[string]chunkPlan{
		"zero":       {Chain: []metadataclient.Node{n1, n2, n3}},
		"zero rf":    {Chain: []metadataclient.Node{n1, n2, n3}, MinWrite: 2},
		"rf below w": {Chain: []metadataclient.Node{n1, n2, n3}, MinWrite: 2, RF: 1},
	} {
		t.Run(name, func(t *testing.T) {
			svc, meta, storage := newWriterHarness(t)

			err := svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, p)
			require.Error(t, err)
			assert.Empty(t, storage.WriteCalls)
			assert.Empty(t, meta.ReplacePipelineNodeCalls)
			assert.Empty(t, meta.CommitChunkCalls)
		})
	}
}

// R14: generations do not restart at 1 for every writeChunk. A resumed
// write of a chunk must outrank the interrupted one, whose claim may still
// be live on a node, or it would be refused with STALE_GENERATION.
func TestUploadChunk_GenerationsIncreaseAcrossCalls(t *testing.T) {
	svc, _, storage := newWriterHarness(t)
	for range 3 {
		require.NoError(t, svc.writeChunk(context.Background(), testFileID, testDescriptor(), testChunkData, testPlan(n1, n2, n3)))
	}
	require.Len(t, storage.WriteCalls, 3)
	for i := 1; i < len(storage.WriteCalls); i++ {
		assert.Greater(t, storage.WriteCalls[i].Header.Generation, storage.WriteCalls[i-1].Header.Generation, "call %d", i)
	}
}
