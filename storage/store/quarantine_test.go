package store

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuarantine_MovesFileAndForgetsChunk(t *testing.T) {
	dir := t.TempDir()
	ds, _ := openStoreAt(t, dir)
	data := makeChunk(1000, 'q')
	require.NoError(t, commitData(t, ds, minChunkId, data))
	chunkPath, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)

	require.NoError(t, ds.Quarantine(minChunkId))

	assert.False(t, ds.Exists(minChunkId))
	assert.NoFileExists(t, chunkPath)
	size, _ := ds.Size()
	assert.Zero(t, size)

	entries, err := os.ReadDir(filepath.Join(dir, quarantineDirName))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.True(t, strings.HasPrefix(entries[0].Name(), minChunkId+"."))
	kept, err := os.ReadFile(filepath.Join(dir, quarantineDirName, entries[0].Name()))
	require.NoError(t, err)
	assert.Equal(t, data, kept, "quarantine keeps the bytes for inspection")

	report, err := ds.Recover()
	require.NoError(t, err)
	assert.Zero(t, report.Reindexed, "quarantined files must never be re-indexed")
	assert.Zero(t, report.UsedBytes)
}

func TestQuarantine_UnknownChunk(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	assert.ErrorIs(t, ds.Quarantine(minChunkId), ChunkNotFound)
}

func TestQuarantine_DuringCommitInProgress(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	require.NoError(t, commitData(t, ds, minChunkId, makeChunk(10, 'c')))
	holdCommitClaim(t, ds, minChunkId)

	assert.ErrorIs(t, ds.Quarantine(minChunkId), ErrCommitInProgress)
	assert.True(t, ds.Exists(minChunkId))
}

// A retried commit must not trust the index alone: if the stored file is
// gone, the retry's source (same SHA-256) is installed in its place.
func TestCommit_DuplicateReplacesMissingFile(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	data := makeChunk(500, 'd')
	require.NoError(t, commitData(t, ds, minChunkId, data))
	chunkPath, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.Remove(chunkPath))

	require.NoError(t, commitData(t, ds, minChunkId, data))

	got, err := ds.Read(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, data, got)
	size, _ := ds.Size()
	assert.Equal(t, uint64(len(data)), size, "replacing a lost copy must not double-count it")
}

// A stored copy whose size no longer matches is corrupt: it is quarantined
// and replaced by the retry's source.
func TestCommit_DuplicateReplacesTruncatedFile(t *testing.T) {
	dir := t.TempDir()
	ds, _ := openStoreAt(t, dir)
	data := makeChunk(500, 't')
	require.NoError(t, commitData(t, ds, minChunkId, data))
	chunkPath, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(chunkPath, 100))

	retry, meta := stageTemp(t, ds, minChunkId, data)
	require.NoError(t, ds.Commit(retry, minChunkId, meta))

	assert.NoFileExists(t, retry)
	got, err := ds.Read(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, data, got)
	_, err = ds.Verify(minChunkId)
	assert.NoError(t, err)
	size, _ := ds.Size()
	assert.Equal(t, uint64(len(data)), size)

	entries, err := os.ReadDir(filepath.Join(dir, quarantineDirName))
	require.NoError(t, err)
	assert.Len(t, entries, 1, "the truncated copy is quarantined, not deleted")
}

// holdCommitClaim marks chunkId as having a commit in flight, as an
// in-progress Commit would, and releases it when the test ends.
func holdCommitClaim(t *testing.T, ds *DiskStore, chunkId string) {
	t.Helper()
	ds.mu.Lock()
	ds.committing[chunkId] = struct{}{}
	ds.mu.Unlock()
	t.Cleanup(func() { ds.release(chunkId, 0, noChange) })
}
