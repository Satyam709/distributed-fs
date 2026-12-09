package store

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openStoreAt opens a DiskStore (and its Bolt index) rooted at dir. The temp
// directory is left at its default (<dir>/tmp). The returned cleanup closes
// the index; it is also registered with t.Cleanup and is safe to call twice.
func openStoreAt(t *testing.T, dir string, opts ...DiskStoreOptions) (*DiskStore, func()) {
	t.Helper()
	cs, err := NewChecksumIndexBoltDB[[]byte](ByteCodec{}, WithDbPath[[]byte](dir))
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	all := append([]DiskStoreOptions{WithRootDir(dir), WithChecksumStore(cs)}, opts...)
	ds, err := NewDiskStore(all...)
	require.NoError(t, err)
	return ds, cs.CleanUp
}

// stageTemp writes data to a fresh temp path for chunkId and returns the path
// together with the metadata Commit expects.
func stageTemp(t *testing.T, ds *DiskStore, chunkId string, data []byte) (string, ChunkMeta) {
	t.Helper()
	path, err := ds.TempPath(chunkId)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o644))
	sum := sha256.Sum256(data)
	return path, ChunkMeta{SHA256: sum[:], Size: int64(len(data))}
}

func commitData(t *testing.T, ds *DiskStore, chunkId string, data []byte) error {
	t.Helper()
	path, meta := stageTemp(t, ds, chunkId, data)
	return ds.Commit(path, chunkId, meta)
}

// ---------------------------------------------------------------------------
// Recover
// ---------------------------------------------------------------------------

func TestRecover_RemovesTempFiles(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())

	require.NoError(t, os.WriteFile(filepath.Join(ds.tempDir, "a.tmp"), []byte("x"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(ds.tempDir, "stray"), []byte("y"), 0o644))

	report, err := ds.Recover()
	require.NoError(t, err)
	assert.Equal(t, 2, report.TempRemoved)

	entries, err := os.ReadDir(ds.tempDir)
	require.NoError(t, err)
	assert.Empty(t, entries, "tmp/ must be empty after Recover")
}

func TestRecover_ReindexesOrphanChunk(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	data := []byte("renamed but never indexed")

	// Simulate a crash between rename and index put.
	path, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, data, 0o644))
	require.False(t, ds.Exists(minChunkId))

	report, err := ds.Recover()
	require.NoError(t, err)
	assert.Equal(t, 1, report.Reindexed)
	assert.Equal(t, uint64(len(data)), report.UsedBytes)

	require.True(t, ds.Exists(minChunkId))
	got, err := ds.Verify(minChunkId)
	require.NoError(t, err)
	want := sha256.Sum256(data)
	assert.Equal(t, want[:], got)
}

func TestRecover_DropsDanglingIndex(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	sum := sha256.Sum256([]byte("gone"))
	require.NoError(t, ds.checksumStore.Put(minChunkId, sum[:]))
	require.True(t, ds.Exists(minChunkId))

	report, err := ds.Recover()
	require.NoError(t, err)
	assert.Equal(t, 1, report.DanglingIndex)
	assert.False(t, ds.Exists(minChunkId))
}

func TestRecover_RestoresUsedSpace(t *testing.T) {
	dir := t.TempDir()
	ds, closeIndex := openStoreAt(t, dir)
	for _, id := range []string{"aaaa0001", "bbbb0002", "cccc0003"} {
		require.NoError(t, commitData(t, ds, id, makeChunk(1000, id[0])))
	}
	closeIndex()

	reopened, _ := openStoreAt(t, dir)
	size, err := reopened.Size()
	require.NoError(t, err)
	require.Equal(t, uint64(0), size, "usedSpace is unknown until Recover runs")

	report, err := reopened.Recover()
	require.NoError(t, err)
	assert.Equal(t, uint64(3000), report.UsedBytes)
	assert.Zero(t, report.Reindexed)
	assert.Zero(t, report.DanglingIndex)

	size, err = reopened.Size()
	require.NoError(t, err)
	assert.Equal(t, uint64(3000), size)
}

// Files that are not chunks in the right shard location (Bolt DB, node_id,
// misplaced .chunk files) must be left alone and not indexed.
func TestRecover_IgnoresForeignFiles(t *testing.T) {
	dir := t.TempDir()
	ds, _ := openStoreAt(t, dir)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "node_id"), []byte("n1"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, minChunkId+".chunk"), []byte("misplaced"), 0o644))

	report, err := ds.Recover()
	require.NoError(t, err)
	assert.Zero(t, report.Reindexed)
	assert.False(t, ds.Exists(minChunkId))
	assert.FileExists(t, filepath.Join(dir, "node_id"))
	assert.FileExists(t, filepath.Join(dir, "checksum.db"))
}

// ---------------------------------------------------------------------------
// Commit
// ---------------------------------------------------------------------------

func TestCommit_IdempotentSameHash(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	data := makeChunk(100, 'i')
	require.NoError(t, commitData(t, ds, minChunkId, data))

	retry, meta := stageTemp(t, ds, minChunkId, data)
	require.NoError(t, ds.Commit(retry, minChunkId, meta))

	assert.NoFileExists(t, retry, "idempotent commit must remove the source")
	size, _ := ds.Size()
	assert.Equal(t, uint64(len(data)), size, "a retried commit must not double-count space")
	got, err := ds.Read(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, data, got)
}

func TestCommit_ConflictDifferentHash(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	original := makeChunk(100, 'o')
	require.NoError(t, commitData(t, ds, minChunkId, original))

	err := commitData(t, ds, minChunkId, makeChunk(100, 'x'))
	assert.ErrorIs(t, err, ErrChunkExists)

	got, readErr := ds.Read(minChunkId)
	require.NoError(t, readErr)
	assert.Equal(t, original, got, "a conflicting commit must not overwrite the chunk")
}

func TestCommit_SizeMismatch(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	path, meta := stageTemp(t, ds, minChunkId, makeChunk(10, 's'))
	meta.Size = 11
	assert.Error(t, ds.Commit(path, minChunkId, meta))
	assert.False(t, ds.Exists(minChunkId))
	size, _ := ds.Size()
	assert.Zero(t, size)
}

// Concurrent commits of distinct chunks must never collectively exceed the
// capacity limit, and usedSpace must equal the bytes actually committed.
func TestCommit_ConcurrentRespectsCapacity(t *testing.T) {
	const n, chunkSize, fit = 20, 100, 7
	ds, _ := openStoreAt(t, t.TempDir(), WithCapacityLimit(fit*chunkSize))

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		committed int
	)
	for i := range n {
		id := makeHexId(i)
		path, meta := stageTemp(t, ds, id, makeChunk(chunkSize, byte(i)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := ds.Commit(path, id, meta)
			if err == nil {
				mu.Lock()
				committed++
				mu.Unlock()
				return
			}
			assert.ErrorIs(t, err, InsufficientSpace)
		}()
	}
	wg.Wait()

	assert.Equal(t, fit, committed)
	size, _ := ds.Size()
	assert.Equal(t, uint64(fit*chunkSize), size)
}

// ---------------------------------------------------------------------------
// TempPath / capacity
// ---------------------------------------------------------------------------

func TestTempPath_Unique(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	p1, err := ds.TempPath(minChunkId)
	require.NoError(t, err)
	p2, err := ds.TempPath(minChunkId)
	require.NoError(t, err)

	assert.NotEqual(t, p1, p2)
	for _, p := range []string{p1, p2} {
		assert.Equal(t, filepath.Clean(ds.tempDir), filepath.Dir(p))
		assert.Contains(t, filepath.Base(p), minChunkId+".")
		assert.Equal(t, ".tmp", filepath.Ext(p))
	}
}

func TestCapacityLimit(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir(), WithCapacityLimit(2000))
	require.NoError(t, commitData(t, ds, "aaaa0001", makeChunk(1500, 'a')))

	free, err := ds.FreeSpace()
	require.NoError(t, err)
	assert.Equal(t, uint64(500), free)

	path, meta := stageTemp(t, ds, "bbbb0002", makeChunk(1500, 'b'))
	err = ds.Commit(path, "bbbb0002", meta)
	assert.ErrorIs(t, err, InsufficientSpace)
	assert.False(t, ds.Exists("bbbb0002"))
	size, _ := ds.Size()
	assert.Equal(t, uint64(1500), size, "a rejected commit must release its reservation")
}

func TestFreeSpace_DiskLimitedWithoutCapacity(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	free, err := ds.FreeSpace()
	require.NoError(t, err)
	assert.Positive(t, free, "with no capacity limit FreeSpace reports filesystem space")
}

func TestNewDiskStore_RejectsTempDirEqualToRoot(t *testing.T) {
	dir := t.TempDir()
	cs, err := NewChecksumIndexBoltDB[[]byte](ByteCodec{}, WithDbPath[[]byte](dir))
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	_, err = NewDiskStore(WithRootDir(dir), WithTempDir(dir), WithChecksumStore(cs))
	assert.Error(t, err, "Recover purges tempDir, so it must not be the root")
}

func TestNewDiskStore_RejectsTempDirAncestorOfRoot(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "data")
	cs, err := NewChecksumIndexBoltDB[[]byte](ByteCodec{}, WithDbPath[[]byte](parent))
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	_, err = NewDiskStore(WithRootDir(root), WithTempDir(parent), WithChecksumStore(cs))
	assert.Error(t, err, "purging an ancestor of rootDir would wipe the chunks")

	_, err = NewDiskStore(WithRootDir(root), WithTempDir(filepath.Join(parent, "data-tmp")), WithChecksumStore(cs))
	assert.NoError(t, err, "a sibling directory is a valid tempDir")
}

// ---------------------------------------------------------------------------
// Commit in progress
// ---------------------------------------------------------------------------

func TestCommit_SameIdInFlightReturnsInProgress(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	holdCommitClaim(t, ds, minChunkId)

	path, meta := stageTemp(t, ds, minChunkId, makeChunk(10, 'p'))
	assert.ErrorIs(t, ds.Commit(path, minChunkId, meta), ErrCommitInProgress)
	assert.FileExists(t, path, "on ErrCommitInProgress the caller still owns the source")
	assert.False(t, ds.Exists(minChunkId))
}

// Racing commits of identical content: each either succeeds or backs off
// with ErrCommitInProgress, and the chunk is stored and counted exactly once.
func TestCommit_ConcurrentSameId(t *testing.T) {
	const n = 8
	ds, _ := openStoreAt(t, t.TempDir())
	data := makeChunk(4096, 'r')

	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		path, meta := stageTemp(t, ds, minChunkId, data)
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = ds.Commit(path, minChunkId, meta)
		}()
	}
	wg.Wait()

	succeeded := 0
	for _, err := range errs {
		if err == nil {
			succeeded++
			continue
		}
		assert.ErrorIs(t, err, ErrCommitInProgress)
	}
	assert.Positive(t, succeeded)
	size, _ := ds.Size()
	assert.Equal(t, uint64(len(data)), size)
	got, err := ds.Read(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, data, got)
}

func TestDelete_DuringCommitInProgress(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	require.NoError(t, commitData(t, ds, minChunkId, makeChunk(10, 'x')))
	holdCommitClaim(t, ds, minChunkId)

	assert.ErrorIs(t, ds.Delete(minChunkId), ErrCommitInProgress)
	assert.True(t, ds.Exists(minChunkId))
	size, _ := ds.Size()
	assert.Equal(t, uint64(10), size)
}

// ---------------------------------------------------------------------------
// Chunk metadata
// ---------------------------------------------------------------------------

func TestMeta_ReturnsCommittedMeta(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	data := makeChunk(BlockSize+1, 'm')
	path, err := ds.TempPath(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o644))
	want := metaOf(data)
	require.NoError(t, ds.Commit(path, minChunkId, want))

	got, err := ds.Meta(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, want, got)

	sum, err := ds.Verify(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, want.SHA256, sum, "Verify still returns the SHA-256")
}

func TestMeta_UnknownChunk(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	_, err := ds.Meta(minChunkId)
	assert.ErrorIs(t, err, ChunkNotFound)
}

func TestCommit_RejectsInconsistentBlockLayout(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	data := makeChunk(BlockSize+1, 'l')
	path, err := ds.TempPath(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o644))
	meta := metaOf(data)
	meta.BlockCRCs = meta.BlockCRCs[:1]

	assert.Error(t, ds.Commit(path, minChunkId, meta))
	assert.False(t, ds.Exists(minChunkId))
}

func TestRecover_ReindexRecordsBlockCRCs(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	data := makeChunk(2*BlockSize+7, 'o')
	path, err := ds.PathForChunk(minChunkId)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, data, 0o644))

	_, err = ds.Recover()
	require.NoError(t, err)

	got, err := ds.Meta(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, metaOf(data), got)
}

func TestWrite_RecordsBlockCRCs(t *testing.T) {
	ds, _ := openStoreAt(t, t.TempDir())
	data := makeChunk(BlockSize+3, 'w')
	require.NoError(t, ds.Write(minChunkId, data))

	got, err := ds.Meta(minChunkId)
	require.NoError(t, err)
	assert.Equal(t, metaOf(data), got)
}

// metaOf returns the full ChunkMeta (SHA-256 and block CRCs) of data.
func metaOf(data []byte) ChunkMeta {
	b := NewMetaBuilder()
	_, _ = b.Write(data)
	return b.Meta()
}
