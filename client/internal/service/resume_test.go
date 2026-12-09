package service

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/client/internal/chunker"
	"github.com/satyam709/distributed-fs/client/internal/manifest"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const resumeName = "resume.bin"

var resumeChain = []metadataclient.Node{n1, n2, n3}

type resumeHarness struct {
	svc     *UploadService
	meta    *metadataclient.MockClient
	storage *storageclient.MockClient
	mgr     *manifest.Manager
	path    string
	m       *manifest.UploadManifest
}

// newResumeHarness writes a 3-chunk source file and the manifest of an
// interrupted upload of it whose chunks in done are committed. A created
// manifest has its pipelines and quorum; one that is not has neither.
func newResumeHarness(t *testing.T, created bool, done ...int) *resumeHarness {
	t.Helper()
	cfg := testConfig(t)
	h := &resumeHarness{
		meta:    metadataclient.NewMockClient(),
		storage: storageclient.NewMockClient(),
		mgr:     manifest.NewManager(cfg.ManifestDir),
	}
	h.svc = NewUploadService(cfg, h.meta, h.storage, h.mgr)
	h.path, _ = createTestFile(t, 3*cfg.ChunkSize)

	descs, err := chunker.GenerateDescriptors(h.path, cfg.ChunkSize)
	require.NoError(t, err)
	info, err := os.Stat(h.path)
	require.NoError(t, err)

	h.m = &manifest.UploadManifest{
		Version:       manifest.Version,
		FileID:        descs[0].FileID,
		Created:       created,
		Filename:      resumeName,
		SourcePath:    h.path,
		SourceSize:    info.Size(),
		SourceModTime: info.ModTime(),
		ChunkSize:     cfg.ChunkSize,
		ChunkStatus:   map[string]bool{},
		Pipelines:     map[string][]metadataclient.Node{},
	}
	for _, d := range descs {
		h.m.ChunkIDs = append(h.m.ChunkIDs, d.ChunkID)
		h.m.ChunkStatus[d.ChunkID] = false
		if created {
			h.m.Pipelines[d.ChunkID] = resumeChain
		}
	}
	for _, i := range done {
		h.m.ChunkStatus[h.m.ChunkIDs[i]] = true
	}
	if created {
		h.m.MinWriteReplicas, h.m.ReplicationFactor = 2, 3
		h.meta.Files[h.m.FileID] = &metadataclient.FileInfo{
			FileID: h.m.FileID, FileName: resumeName, FileSize: info.Size(),
			ChunkSize: cfg.ChunkSize, ChunkIDs: h.m.ChunkIDs, Status: "creating",
		}
	}
	require.NoError(t, h.mgr.Create(h.m))
	return h
}

func (h *resumeHarness) resume(progress ProgressCallback) (*UploadResult, error) {
	return h.svc.Resume(context.Background(), h.path, resumeName, progress)
}

func writtenChunkIDs(s *storageclient.MockClient) []string {
	ids := make([]string, len(s.WriteCalls))
	for i, c := range s.WriteCalls {
		ids[i] = c.Header.ChunkID
	}
	return ids
}

func TestResume_SkipsDoneChunks(t *testing.T) {
	h := newResumeHarness(t, true, 0)
	progress, records := newProgressCollector()

	res, err := h.resume(progress)
	require.NoError(t, err)

	assert.ElementsMatch(t, h.m.ChunkIDs[1:], writtenChunkIDs(h.storage), "only the pending chunks are written")
	assert.Empty(t, h.meta.CreateFileCalls, "the file was already created")
	require.Len(t, h.meta.CommitFileCalls, 1)
	assert.Equal(t, h.m.FileID, h.meta.CommitFileCalls[0].FileID)
	assert.False(t, h.mgr.Exists(h.m.FileID), "the manifest is deleted after CommitFile")
	assert.Equal(t, h.m.FileID, res.FileID)
	assert.Equal(t, 3, res.ChunksTotal)
	assert.Equal(t, 3, res.ChunksDone)

	require.Len(t, *records, 3)
	assert.Equal(t, progressRecord{ChunkIndex: 0, Total: 3, Bytes: 1024}, (*records)[0], "the skipped chunk is reported done first")
	var bytes int64
	for _, r := range *records {
		require.NoError(t, r.Err)
		bytes += r.Bytes
	}
	assert.Equal(t, h.m.SourceSize, bytes, "the reported bytes add up to the file")
}

// Review Focus 5: a source changed since the interrupted upload must never
// be resumed, or the file would mix old and new chunks.
func TestResume_SourceChanged(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, path string){
		"mtime": func(t *testing.T, path string) {
			later := time.Now().Add(time.Hour)
			require.NoError(t, os.Chtimes(path, later, later))
		},
		"size": func(t *testing.T, path string) {
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.NoError(t, os.Truncate(path, 2*1024))
			require.NoError(t, os.Chtimes(path, info.ModTime(), info.ModTime()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newResumeHarness(t, true, 0)
			change(t, h.path)

			_, err := h.resume(nil)
			require.ErrorIs(t, err, ErrSourceChanged)

			assert.Empty(t, h.meta.GetFileByNameCalls)
			assert.Empty(t, h.meta.CreateFileCalls)
			assert.Empty(t, h.meta.ReplacePipelineNodeCalls)
			assert.Empty(t, h.meta.CommitChunkCalls)
			assert.Empty(t, h.meta.CommitFileCalls)
			assert.Empty(t, h.storage.WriteCalls)
			assert.True(t, h.mgr.Exists(h.m.FileID), "the manifest is kept")
		})
	}
}

// The interrupted run committed the file but died before deleting the
// manifest: resume finds it complete and writes nothing.
func TestResume_AlreadyCommitted(t *testing.T) {
	h := newResumeHarness(t, true, 0, 1, 2)
	h.meta.Files[h.m.FileID].Status = "complete"

	res, err := h.resume(nil)
	require.NoError(t, err)

	assert.Equal(t, h.m.FileID, res.FileID)
	assert.Equal(t, 3, res.ChunksDone)
	assert.Equal(t, []string{resumeName}, h.meta.GetFileByNameCalls)
	assert.Empty(t, h.storage.WriteCalls)
	assert.Empty(t, h.meta.CreateFileCalls)
	assert.Empty(t, h.meta.CommitFileCalls)
	assert.False(t, h.mgr.Exists(h.m.FileID))
}

// The interrupted run's CreateFile was applied but its response was lost:
// the retry answers AlreadyExists, so pipelines and quorum are unknown and
// come from ReplacePipelineNode (R9).
func TestResume_CreateFileLost(t *testing.T) {
	h := newResumeHarness(t, false)
	h.meta.Files[h.m.FileID] = &metadataclient.FileInfo{FileID: h.m.FileID, FileName: resumeName, Status: "creating"}
	h.meta.CreateFileErr = status.Error(codes.AlreadyExists, "file exists")
	h.meta.ReplacementNodes = resumeChain

	_, err := h.resume(nil)
	require.NoError(t, err)

	require.Len(t, h.meta.CreateFileCalls, 1)
	assert.Equal(t, h.m.ChunkIDs, h.meta.CreateFileCalls[0].ChunkIDs, "CreateFile retries with the saved chunk IDs")
	require.NotEmpty(t, h.meta.ReplacePipelineNodeCalls)
	assert.Equal(t, 0, h.meta.ReplacePipelineNodeCalls[0].Count, "the first pick asks for RF nodes")
	assert.ElementsMatch(t, h.m.ChunkIDs, writtenChunkIDs(h.storage))
	for _, c := range h.storage.WriteCalls {
		assert.Equal(t, resumeChain, c.Chain, "chunk %s", c.Header.ChunkID)
	}
	require.Len(t, h.meta.CommitChunkCalls, 3)
	require.Len(t, h.meta.CommitFileCalls, 1)
	assert.False(t, h.mgr.Exists(h.m.FileID))
}

// R9: the quorum learned from ReplacePipelineNode is persisted, so a later
// resume does not have to learn it again.
func TestResume_CreateFileLostPersistsQuorum(t *testing.T) {
	h := newResumeHarness(t, false)
	h.meta.CreateFileErr = status.Error(codes.AlreadyExists, "file exists")
	h.meta.ReplacementNodes = resumeChain
	h.meta.CommitFileErr = status.Error(codes.Unavailable, "no leader")

	_, err := h.resume(nil)
	require.Error(t, err)

	m, err := h.mgr.Load(h.m.FileID)
	require.NoError(t, err)
	assert.True(t, m.Created)
	assert.Equal(t, 2, m.MinWriteReplicas)
	assert.Equal(t, 3, m.ReplicationFactor)
	for _, id := range h.m.ChunkIDs {
		assert.True(t, m.ChunkStatus[id], "chunk %s", id)
	}
}

func TestResume_Expired(t *testing.T) {
	h := newResumeHarness(t, true, 0)
	h.meta.CommitChunkErrs = []error{status.Error(codes.NotFound, "file is not being uploaded")}

	_, err := h.resume(nil)
	require.ErrorIs(t, err, ErrUploadExpired)
	assert.Empty(t, h.meta.CommitFileCalls)
	assert.False(t, h.mgr.Exists(h.m.FileID), "an expired upload cannot be resumed")
}

func TestResume_NoManifest(t *testing.T) {
	h := newResumeHarness(t, true)

	_, err := h.svc.Resume(context.Background(), h.path, "other.bin", nil)
	require.ErrorIs(t, err, manifest.ErrNoManifest)
	assert.Empty(t, h.meta.GetFileByNameCalls)
}

func TestUpload_InterruptedLeavesManifest(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxParallelUploads = 1
	meta := metadataclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)
	svc := NewUploadService(cfg, meta, storageclient.NewMockClient(), mgr)
	path, _ := createTestFile(t, 3*cfg.ChunkSize)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	progress := func(chunkIndex, _ int, _ int64, err error) {
		if chunkIndex == 0 && err == nil {
			cancel()
		}
	}

	_, err := svc.Upload(ctx, path, resumeName, progress)
	require.ErrorIs(t, err, context.Canceled)

	abs, err := filepath.Abs(path)
	require.NoError(t, err)
	m, err := mgr.FindResumable(abs, resumeName)
	require.NoError(t, err)
	require.Len(t, m.ChunkIDs, 3)
	assert.True(t, m.Created)
	assert.Equal(t, 2, m.MinWriteReplicas)
	assert.Equal(t, 3, m.ReplicationFactor)
	assert.Len(t, m.Pipelines, 3)
	assert.True(t, m.ChunkStatus[m.ChunkIDs[0]], "chunk 0 committed")
	assert.False(t, m.ChunkStatus[m.ChunkIDs[1]])
	assert.False(t, m.ChunkStatus[m.ChunkIDs[2]])
}

// Only CommitFile is left and the upload lease expired: CommitFile answers
// NotFound, which is ErrUploadExpired, so the dead manifest is deleted.
func TestResume_CommitFileExpired(t *testing.T) {
	h := newResumeHarness(t, true, 0, 1, 2)
	h.meta.CommitFileErr = status.Error(codes.NotFound, "file is not being uploaded")

	_, err := h.resume(nil)
	require.ErrorIs(t, err, ErrUploadExpired)
	assert.Empty(t, h.storage.WriteCalls)
	require.Len(t, h.meta.CommitFileCalls, 1)
	assert.False(t, h.mgr.Exists(h.m.FileID), "an expired upload cannot be resumed")
}

func TestUpload_CommitFileExpired(t *testing.T) {
	cfg := testConfig(t)
	meta := metadataclient.NewMockClient()
	meta.CommitFileErr = status.Error(codes.NotFound, "file is not being uploaded")
	mgr := manifest.NewManager(cfg.ManifestDir)
	svc := NewUploadService(cfg, meta, storageclient.NewMockClient(), mgr)
	path, _ := createTestFile(t, 3*cfg.ChunkSize)

	res, err := svc.Upload(context.Background(), path, resumeName, nil)
	require.ErrorIs(t, err, ErrUploadExpired)
	require.NotNil(t, res)
	assert.False(t, mgr.Exists(res.FileID), "an expired upload cannot be resumed")
}

// The first CreateFile was applied but its response was lost in a leader
// change; the retry answers AlreadyExists for the client's own FileID. The
// upload confirms the file is its own and still being uploaded (through
// ReplacePipelineNode, which also learns the quorum) and carries on.
func TestUpload_CreateFileLostResponse(t *testing.T) {
	cfg := testConfig(t)
	meta := metadataclient.NewMockClient()
	meta.CreateFileErr = status.Error(codes.AlreadyExists, "file id already exists")
	meta.ReplacementNodes = resumeChain
	mgr := manifest.NewManager(cfg.ManifestDir)
	storage := storageclient.NewMockClient()
	svc := NewUploadService(cfg, meta, storage, mgr)
	path, _ := createTestFile(t, 3*cfg.ChunkSize)

	res, err := svc.Upload(context.Background(), path, resumeName, nil)
	require.NoError(t, err)

	require.Len(t, meta.CreateFileCalls, 1)
	require.NotEmpty(t, meta.ReplacePipelineNodeCalls)
	assert.Equal(t, res.FileID, meta.ReplacePipelineNodeCalls[0].FileID)
	assert.Equal(t, 0, meta.ReplacePipelineNodeCalls[0].Count, "the first pick asks for RF nodes")
	assert.Len(t, storage.WriteCalls, 3)
	require.Len(t, meta.CommitChunkCalls, 3)
	require.Len(t, meta.CommitFileCalls, 1)
	assert.Equal(t, 3, res.ChunksDone)
	assert.False(t, mgr.Exists(res.FileID))
}

// AlreadyExists for a name another file owns: metadata has no upload of
// this FileID, so the upload fails with ErrNameTaken, writes nothing and
// leaves no manifest behind.
func TestUpload_CreateFileNameTaken(t *testing.T) {
	cfg := testConfig(t)
	meta := metadataclient.NewMockClient()
	meta.CreateFileErr = status.Error(codes.AlreadyExists, "name already exists")
	meta.ReplacePipelineNodeErrs = []error{status.Error(codes.NotFound, "chunk not found")}
	mgr := manifest.NewManager(cfg.ManifestDir)
	storage := storageclient.NewMockClient()
	svc := NewUploadService(cfg, meta, storage, mgr)
	path, _ := createTestFile(t, 3*cfg.ChunkSize)

	_, err := svc.Upload(context.Background(), path, resumeName, nil)
	require.ErrorIs(t, err, ErrNameTaken)
	assert.Equal(t, codes.AlreadyExists, status.Code(err))
	assert.Empty(t, storage.WriteCalls)
	assert.Empty(t, meta.CommitFileCalls)
	entries, err := os.ReadDir(cfg.ManifestDir)
	require.NoError(t, err)
	assert.Empty(t, entries, "a name collision leaves no manifest")
}
