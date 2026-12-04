package manifest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestManager(t *testing.T) *Manager {
	t.Helper()
	return NewManager(t.TempDir())
}

func sampleManifest() *UploadManifest {
	return &UploadManifest{
		Version:    Version,
		FileID:     "test-file-id-001",
		Filename:   "report.pdf",
		SourcePath: "/data/report.pdf",
		SourceSize: 10 * 1024 * 1024,
		ChunkSize:  4 * 1024 * 1024,
		ChunkIDs:   []string{"chunk-aaa", "chunk-bbb", "chunk-ccc"},
		ChunkStatus: map[string]bool{
			"chunk-aaa": false,
			"chunk-bbb": false,
			"chunk-ccc": false,
		},
	}
}

func TestCreateAndLoad(t *testing.T) {
	mgr := newTestManager(t)
	m := sampleManifest()

	if err := mgr.Create(m); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	loaded, err := mgr.Load(m.FileID)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if loaded.FileID != m.FileID {
		t.Errorf("FileID: got %s, want %s", loaded.FileID, m.FileID)
	}
	if loaded.Filename != m.Filename {
		t.Errorf("Filename: got %s, want %s", loaded.Filename, m.Filename)
	}
	if loaded.SourceSize != m.SourceSize {
		t.Errorf("SourceSize: got %d, want %d", loaded.SourceSize, m.SourceSize)
	}
	if loaded.ChunkSize != m.ChunkSize {
		t.Errorf("ChunkSize: got %d, want %d", loaded.ChunkSize, m.ChunkSize)
	}
	if len(loaded.ChunkStatus) != len(m.ChunkStatus) {
		t.Errorf("ChunkStatus length: got %d, want %d", len(loaded.ChunkStatus), len(m.ChunkStatus))
	}
	for id, done := range loaded.ChunkStatus {
		if done {
			t.Errorf("chunk %s should be pending, got done", id)
		}
	}
}

func TestExists(t *testing.T) {
	mgr := newTestManager(t)
	m := sampleManifest()

	if mgr.Exists(m.FileID) {
		t.Error("Exists should return false before Create")
	}

	if err := mgr.Create(m); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	if !mgr.Exists(m.FileID) {
		t.Error("Exists should return true after Create")
	}
}

func TestMarkChunkDone(t *testing.T) {
	mgr := newTestManager(t)
	m := sampleManifest()

	if err := mgr.Create(m); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	if err := mgr.MarkChunkDone(m.FileID, "chunk-aaa"); err != nil {
		t.Fatalf("MarkChunkDone failed: %v", err)
	}

	loaded, err := mgr.Load(m.FileID)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if !loaded.ChunkStatus["chunk-aaa"] {
		t.Error("chunk-aaa should be done")
	}
	if loaded.ChunkStatus["chunk-bbb"] {
		t.Error("chunk-bbb should still be pending")
	}
	if loaded.ChunkStatus["chunk-ccc"] {
		t.Error("chunk-ccc should still be pending")
	}
}

func TestDelete(t *testing.T) {
	mgr := newTestManager(t)
	m := sampleManifest()

	if err := mgr.Create(m); err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if !mgr.Exists(m.FileID) {
		t.Fatal("manifest should exist after Create")
	}

	if err := mgr.Delete(m.FileID); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if mgr.Exists(m.FileID) {
		t.Error("manifest should not exist after Delete")
	}
}

func TestDeleteNonExistent(t *testing.T) {
	mgr := newTestManager(t)
	// Deleting a non-existent manifest should not error
	if err := mgr.Delete("does-not-exist"); err != nil {
		t.Errorf("Delete non-existent should not error, got: %v", err)
	}
}

func TestGetPendingChunks(t *testing.T) {
	mgr := newTestManager(t)
	m := sampleManifest()

	if err := mgr.Create(m); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	// All chunks should be pending initially
	pending, err := mgr.GetPendingChunks(m.FileID)
	if err != nil {
		t.Fatalf("GetPendingChunks failed: %v", err)
	}
	if len(pending) != 3 {
		t.Fatalf("expected 3 pending chunks, got %d", len(pending))
	}

	// Mark one done
	if err := mgr.MarkChunkDone(m.FileID, "chunk-bbb"); err != nil {
		t.Fatalf("MarkChunkDone failed: %v", err)
	}

	pending, err = mgr.GetPendingChunks(m.FileID)
	if err != nil {
		t.Fatalf("GetPendingChunks failed: %v", err)
	}
	if len(pending) != 2 {
		t.Fatalf("expected 2 pending chunks, got %d", len(pending))
	}

	// Ensure the done chunk is not in the pending list
	for _, id := range pending {
		if id == "chunk-bbb" {
			t.Error("chunk-bbb should not be in pending list")
		}
	}
}

func TestGetPendingChunks_AllDone(t *testing.T) {
	mgr := newTestManager(t)
	m := sampleManifest()

	if err := mgr.Create(m); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	for id := range m.ChunkStatus {
		if err := mgr.MarkChunkDone(m.FileID, id); err != nil {
			t.Fatalf("MarkChunkDone(%s) failed: %v", id, err)
		}
	}

	pending, err := mgr.GetPendingChunks(m.FileID)
	if err != nil {
		t.Fatalf("GetPendingChunks failed: %v", err)
	}
	if len(pending) != 0 {
		t.Errorf("expected 0 pending chunks, got %d", len(pending))
	}
}

func TestConcurrentMarkChunkDone(t *testing.T) {
	mgr := newTestManager(t)

	// Create manifest with many chunks
	chunks := make(map[string]bool)
	for i := 0; i < 20; i++ {
		chunks[fmt.Sprintf("chunk-%03d", i)] = false
	}
	m := &UploadManifest{
		Version:     Version,
		FileID:      "concurrent-test",
		Filename:    "big.dat",
		SourceSize:  20 * 1024,
		ChunkSize:   1024,
		ChunkStatus: chunks,
	}

	if err := mgr.Create(m); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	// Mark all chunks done concurrently
	var wg sync.WaitGroup
	errCh := make(chan error, 20)
	for id := range chunks {
		wg.Add(1)
		go func(chunkID string) {
			defer wg.Done()
			if err := mgr.MarkChunkDone(m.FileID, chunkID); err != nil {
				errCh <- err
			}
		}(id)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("concurrent MarkChunkDone error: %v", err)
	}

	// Verify all done
	pending, err := mgr.GetPendingChunks(m.FileID)
	if err != nil {
		t.Fatalf("GetPendingChunks failed: %v", err)
	}
	if len(pending) != 0 {
		t.Errorf("expected 0 pending after concurrent marks, got %d", len(pending))
	}
}

func TestLoadNonExistent(t *testing.T) {
	mgr := newTestManager(t)
	_, err := mgr.Load("nonexistent-file-id")
	if err == nil {
		t.Error("Load non-existent should return error")
	}
}

// tmpFiles returns the leftover temp files in dir.
func tmpFiles(t *testing.T, dir string) []string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.tmp"))
	require.NoError(t, err)
	return matches
}

// Every write goes through a temp file renamed over the manifest, so a
// crash never leaves a torn manifest and no temp file survives a write.
func TestManifest_AtomicWrite(t *testing.T) {
	dir := t.TempDir()
	mgr := NewManager(dir)
	m := sampleManifest()
	m.Pipelines = map[string][]metadataclient.Node{"chunk-aaa": {{ID: "n1", Addr: "n1:4000"}}}
	m.SourceModTime = time.Date(2026, 12, 4, 10, 30, 0, 123456789, time.UTC)

	require.NoError(t, mgr.Create(m))
	assert.Empty(t, tmpFiles(t, dir))

	require.NoError(t, mgr.MarkChunkDone(m.FileID, "chunk-aaa"))
	assert.Empty(t, tmpFiles(t, dir))
	before, err := os.Stat(filepath.Join(dir, m.FileID+".json"))
	require.NoError(t, err)

	m.Created = true
	m.MinWriteReplicas, m.ReplicationFactor = 2, 3
	m.ChunkStatus["chunk-aaa"] = true
	require.NoError(t, mgr.Update(m))
	assert.Empty(t, tmpFiles(t, dir))
	after, err := os.Stat(filepath.Join(dir, m.FileID+".json"))
	require.NoError(t, err)
	assert.False(t, os.SameFile(before, after), "a write replaces the manifest file rather than rewriting it in place")

	loaded, err := mgr.Load(m.FileID)
	require.NoError(t, err)
	assert.Equal(t, m.ChunkIDs, loaded.ChunkIDs)
	assert.True(t, loaded.Created)
	assert.True(t, loaded.ChunkStatus["chunk-aaa"])
	assert.Equal(t, m.Pipelines, loaded.Pipelines)
	assert.Equal(t, 2, loaded.MinWriteReplicas)
	assert.Equal(t, 3, loaded.ReplicationFactor)
	assert.True(t, m.SourceModTime.Equal(loaded.SourceModTime), "mod time survives the round trip")

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Len(t, entries, 1, "only the manifest itself is left")
}

func TestFindResumable_MatchesPathAndName(t *testing.T) {
	mgr := newTestManager(t)

	_, err := mgr.FindResumable("/data/report.pdf", "report.pdf")
	require.ErrorIs(t, err, ErrNoManifest, "no manifest directory yet")

	want := sampleManifest()
	require.NoError(t, mgr.Create(want))

	otherName := sampleManifest()
	otherName.FileID, otherName.Filename = "other-name", "copy.pdf"
	require.NoError(t, mgr.Create(otherName))

	otherPath := sampleManifest()
	otherPath.FileID, otherPath.SourcePath = "other-path", "/data/elsewhere.pdf"
	require.NoError(t, mgr.Create(otherPath))

	got, err := mgr.FindResumable("/data/report.pdf", "report.pdf")
	require.NoError(t, err)
	assert.Equal(t, want.FileID, got.FileID)

	_, err = mgr.FindResumable("/data/report.pdf", "missing.pdf")
	require.ErrorIs(t, err, ErrNoManifest)
}

// A manifest from before resumable uploads lacks the source identity a
// resume needs, so it is never offered.
func TestFindResumable_IgnoresV1(t *testing.T) {
	dir := t.TempDir()
	mgr := NewManager(dir)

	v1 := map[string]any{
		"file_id":      "legacy",
		"filename":     "report.pdf",
		"source_path":  "/data/report.pdf",
		"total_size":   1024,
		"chunk_size":   1024,
		"chunk_status": map[string]bool{"c": false},
	}
	data, err := json.Marshal(v1)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "legacy.json"), data, 0o644))

	_, err = mgr.FindResumable("/data/report.pdf", "report.pdf")
	require.ErrorIs(t, err, ErrNoManifest)
}
