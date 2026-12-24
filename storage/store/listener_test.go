package store

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingListener records events as "+id" and "-id".
type recordingListener struct {
	mu     sync.Mutex
	events []string
}

func (r *recordingListener) ChunkAdded(id string)   { r.add("+" + id) }
func (r *recordingListener) ChunkRemoved(id string) { r.add("-" + id) }

func (r *recordingListener) add(e string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *recordingListener) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.events
	r.events = nil
	return out
}

func storeWithListener(t *testing.T) (*DiskStore, *recordingListener) {
	t.Helper()
	l := &recordingListener{}
	ds, _ := openStoreAt(t, t.TempDir(), WithChangeListener(l))
	return ds, l
}

func TestListener_CommitDeleteQuarantine(t *testing.T) {
	ds, l := storeWithListener(t)
	const other = "zyxwvuts9876"

	require.NoError(t, commitData(t, ds, minChunkId, []byte("one")))
	require.NoError(t, commitData(t, ds, other, []byte("two")))
	assert.Equal(t, []string{"+" + minChunkId, "+" + other}, l.take())

	require.NoError(t, ds.Delete(minChunkId))
	require.NoError(t, ds.Quarantine(other))
	assert.Equal(t, []string{"-" + minChunkId, "-" + other}, l.take())

	require.NoError(t, ds.Write(minChunkId, []byte("direct")))
	assert.Equal(t, []string{"+" + minChunkId}, l.take())
}

func TestListener_IdempotentAndReplacingCommitsReportAdded(t *testing.T) {
	ds, l := storeWithListener(t)
	data := []byte("same content")
	require.NoError(t, commitData(t, ds, minChunkId, data))
	require.NoError(t, commitData(t, ds, minChunkId, data))

	path, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.Remove(path))
	require.NoError(t, commitData(t, ds, minChunkId, data))

	assert.Equal(t, []string{"+" + minChunkId, "+" + minChunkId, "+" + minChunkId}, l.take())
}

func TestListener_FailuresReportNothing(t *testing.T) {
	ds, l := storeWithListener(t)
	require.NoError(t, commitData(t, ds, minChunkId, []byte("one")))
	l.take()

	assert.ErrorIs(t, commitData(t, ds, minChunkId, []byte("different")), ErrChunkExists)
	assert.ErrorIs(t, ds.Delete("unknown12345"), ChunkNotFound)
	assert.ErrorIs(t, ds.Quarantine("unknown12345"), ChunkNotFound)

	holdCommitClaim(t, ds, "busybusy1234")
	assert.ErrorIs(t, ds.Delete("busybusy1234"), ErrCommitInProgress)

	assert.Empty(t, l.take())
}

// An indexed chunk whose file vanished must stop being listed, or full block
// reports would keep re-adding it after every delete instruction.
func TestDelete_MissingFileDropsIndexEntry(t *testing.T) {
	ds, l := storeWithListener(t)
	data := []byte("soon lost")
	require.NoError(t, commitData(t, ds, minChunkId, data))
	l.take()
	path, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.Remove(path))

	assert.ErrorIs(t, ds.Delete(minChunkId), ChunkNotFound)

	assert.False(t, ds.Exists(minChunkId))
	ids, err := ds.List()
	require.NoError(t, err)
	assert.NotContains(t, ids, minChunkId)
	size, err := ds.Size()
	require.NoError(t, err)
	assert.Zero(t, size, "the lost file's bytes are no longer counted")
	assert.Equal(t, []string{"-" + minChunkId}, l.take())
	assert.ErrorIs(t, ds.Delete(minChunkId), ChunkNotFound, "a second delete finds nothing")
	assert.Empty(t, l.take())
}

func TestListener_RecoverReportsNothing(t *testing.T) {
	ds, l := storeWithListener(t)
	path, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("orphan"), 0o644))

	report, err := ds.Recover()
	require.NoError(t, err)
	require.Equal(t, 1, report.Reindexed)
	assert.Empty(t, l.take(), "the first full block report covers recovered chunks")
}
