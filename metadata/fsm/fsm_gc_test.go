package fsm

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Garbage collection: deleting files, purging chunks, expired uploads.

var gcT0 = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

func applyOK(t *testing.T, m *MetadataFSM, typ MetadataCmdType, payload any) {
	t.Helper()
	require.Nil(t, m.Apply(makeRaftLog(t, typ, payload)))
}

func applyErr(t *testing.T, m *MetadataFSM, typ MetadataCmdType, payload any) error {
	t.Helper()
	out := m.Apply(makeRaftLog(t, typ, payload))
	if out == nil {
		return nil
	}
	err, ok := out.(error)
	require.True(t, ok, "Apply returned a non-error %T", out)
	return err
}

// gcCompleteFile creates file fileID with chunkIDs, commits every chunk on
// replicas and commits the file.
func gcCompleteFile(t *testing.T, m *MetadataFSM, fileID string, chunkIDs []string, replicas ...string) {
	t.Helper()
	for _, id := range replicas {
		seedNode(t, m, id, id+":4000")
	}
	applyOK(t, m, CmdCreateFile, CommandCreateFile{
		FileID: fileID, FileName: fileID + ".bin", ChunkIDs: chunkIDs,
		FileSize: uint64(len(chunkIDs)), ChunkSize: 1, CreatedAt: gcT0,
	})
	for _, cid := range chunkIDs {
		applyOK(t, m, CmdCommitChunk, CommandCommitChunk{
			ChunkID: cid, FileID: fileID, NodeIDs: replicas, Checksum: []byte("sum"), Size: 1, CommittedAt: gcT0,
		})
	}
	applyOK(t, m, CmdCommitFile, CommandCommitFile{FileID: fileID, FileSize: uint64(len(chunkIDs)), UpdatedAt: gcT0})
}

func evict(t *testing.T, m *MetadataFSM, chunkID, nodeID string) {
	t.Helper()
	applyOK(t, m, CmdEvictChunkFromNode, CommandEvictChunkFromNode{ChunkID: chunkID, NodeID: nodeID, EvictedAt: gcT0})
}

func TestDeleteFile_MarksChunksDeleting(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c2", "c1"}, "a", "b")

	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	assert.Equal(t, []string{"c1", "c2"}, m.DeletionsForNode("a", 10))
	assert.Equal(t, []string{"c1", "c2"}, m.DeletionsForNode("b", 10))
	assert.Equal(t, []string{"c1"}, m.DeletionsForNode("a", 1), "the batch limit caps the result")
	assert.Empty(t, m.DeletionsForNode("z", 10))

	for _, cid := range []string{"c1", "c2"} {
		ck, err := m.GetChunk(cid)
		require.NoError(t, err)
		assert.Equal(t, ChunkStatusDeleting, ck.Status)
	}
	f, err := m.GetFile("f1")
	require.NoError(t, err, "the file record stays until its chunks are purged")
	assert.Equal(t, FileStatusDeleted, f.Status)
	_, err = m.GetFileByName("f1.bin")
	assert.ErrorIs(t, err, ErrFileNotFound, "the name is freed at once")
}

func TestEvict_PurgesDeletingChunkAndFile(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1", "c2"}, "a", "b")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	evict(t, m, "c1", "a")
	evict(t, m, "c1", "b")
	_, err := m.GetChunk("c1")
	assert.ErrorIs(t, err, ErrChunkNotFound, "a deleting chunk with no replicas left is purged")
	_, err = m.GetFile("f1")
	require.NoError(t, err, "the file stays while one of its chunks remains")

	evict(t, m, "c2", "a")
	evict(t, m, "c2", "b")
	_, err = m.GetChunk("c2")
	assert.ErrorIs(t, err, ErrChunkNotFound)
	_, err = m.GetFile("f1")
	assert.ErrorIs(t, err, ErrFileNotFound, "the file is purged with its last chunk")
	assert.Empty(t, m.DeletionsForNode("a", 10))
}

func TestEvict_KeepsCompleteChunkWithNoReplicas(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")

	evict(t, m, "c1", "a")

	ck, err := m.GetChunk("c1")
	require.NoError(t, err, "only deleting chunks are purged")
	assert.Equal(t, ChunkStatusComplete, ck.Status)
	assert.Empty(t, ck.Replicas)
}

func TestDeleteFile_CreatingWithNoReplicasPurgedImmediately(t *testing.T) {
	m := newTestFSM(t)
	seedNode(t, m, "a", "a:4000")
	applyOK(t, m, CmdCreateFile, CommandCreateFile{
		FileID: "f1", FileName: "up.bin", ChunkIDs: []string{"c1", "c2"}, FileSize: 2, ChunkSize: 1, CreatedAt: gcT0,
	})

	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	for _, cid := range []string{"c1", "c2"} {
		_, err := m.GetChunk(cid)
		assert.ErrorIs(t, err, ErrChunkNotFound)
	}
	_, err := m.GetFile("f1")
	assert.ErrorIs(t, err, ErrFileNotFound)
	_, err = m.GetFileByName("up.bin")
	assert.ErrorIs(t, err, ErrFileNotFound)
}

func TestDeleteFile_PartlyUploadedKeepsOnlyCommittedChunks(t *testing.T) {
	m := newTestFSM(t)
	seedNode(t, m, "a", "a:4000")
	applyOK(t, m, CmdCreateFile, CommandCreateFile{
		FileID: "f1", FileName: "up.bin", ChunkIDs: []string{"c1", "c2"}, FileSize: 2, ChunkSize: 1, CreatedAt: gcT0,
	})
	applyOK(t, m, CmdCommitChunk, CommandCommitChunk{
		ChunkID: "c1", FileID: "f1", NodeIDs: []string{"a"}, Checksum: []byte("s"), Size: 1, CommittedAt: gcT0,
	})

	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	assert.Equal(t, []string{"c1"}, m.DeletionsForNode("a", 10))
	_, err := m.GetChunk("c2")
	assert.ErrorIs(t, err, ErrChunkNotFound)

	evict(t, m, "c1", "a")
	_, err = m.GetFile("f1")
	assert.ErrorIs(t, err, ErrFileNotFound)
}

func TestDeleteFile_AlreadyDeletedIsNotFound(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	err := applyErr(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})
	assert.ErrorIs(t, err, ErrFileNotFound)
	assert.ErrorIs(t, applyErr(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "ghost"}), ErrFileNotFound)
}

func TestDeletingChunk_CommitIsNotFoundAndRecordsLateCopy(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")
	seedNode(t, m, "late", "late:4000")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	err := applyErr(t, m, CmdCommitChunk, CommandCommitChunk{
		ChunkID: "c1", FileID: "f1", NodeIDs: []string{"late"}, Checksum: []byte("other"), Size: 1,
	})
	assert.ErrorIs(t, err, ErrFileNotFound, "a commit to a deleted file is NotFound, never retried")
	assert.NotErrorIs(t, err, ErrChunkNotCommittable)

	assert.Equal(t, []string{"c1"}, m.DeletionsForNode("late", 10), "the late copy is deleted too")
	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "late"}, ck.Replicas)
	assert.Equal(t, ChunkStatusDeleting, ck.Status)
	assert.Equal(t, []byte("sum"), ck.Checksum, "the late commit changes nothing else")
}

func TestDeletingChunk_IsNeverLost(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	applyOK(t, m, CmdMarkChunkLost, CommandMarkChunkLost{ChunkID: "c1"})
	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, ChunkStatusDeleting, ck.Status, "a deleting chunk is never marked lost")
}

func TestDeletedFile_PurgeSurvivesSnapshotRestore(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1", "c2"}, "a")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})
	evict(t, m, "c1", "a") // partly purged: c1 gone, c2 still deleting

	data := snapshotAndPersist(t, m)
	m2 := newTestFSM(t)
	require.NoError(t, m2.Restore(io.NopCloser(bytes.NewReader(data))))

	_, err := m2.GetChunk("c1")
	assert.ErrorIs(t, err, ErrChunkNotFound)
	assert.Equal(t, []string{"c2"}, m2.DeletionsForNode("a", 10))
	_, err = m2.GetFileByName("f1.bin")
	assert.ErrorIs(t, err, ErrFileNotFound, "a deleted file holds no name after restore")

	evict(t, m2, "c2", "a")
	_, err = m2.GetFile("f1")
	assert.ErrorIs(t, err, ErrFileNotFound, "the restored file is purged with its last chunk")
}

func TestDeletionsForNode_NonPositiveLimitReturnsNone(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})

	assert.Empty(t, m.DeletionsForNode("a", 0))
	assert.Empty(t, m.DeletionsForNode("a", -1))
}

func TestEvict_IdempotentWhenAbsent(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a", "b")

	evict(t, m, "c1", "z")
	evict(t, m, "c1", "a")
	evict(t, m, "c1", "a")

	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"b"}, ck.Replicas)
}

func TestExpiredUploads(t *testing.T) {
	m := newTestFSM(t)
	for i, id := range []string{"old-b", "old-a", "fresh"} {
		applyOK(t, m, CmdCreateFile, CommandCreateFile{
			FileID: id, FileName: id, ChunkIDs: []string{"c-" + id}, FileSize: 1, ChunkSize: 1,
			CreatedAt: gcT0.Add(time.Duration(i) * time.Hour),
		})
	}
	gcCompleteFile(t, m, "done", []string{"c-done"}, "a")

	cutoff := gcT0.Add(90 * time.Minute)
	assert.Equal(t, []string{"old-a", "old-b"}, m.ExpiredUploads(cutoff))
	assert.Empty(t, m.ExpiredUploads(gcT0), "CreatedAt must be strictly before the cutoff")
}
