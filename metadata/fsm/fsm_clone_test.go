package fsm

import (
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedCommittedChunk registers nodes a, b, c, creates a file holding
// "chunk-1" and commits the chunk on all three nodes through Apply.
func seedCommittedChunk(t *testing.T, m *MetadataFSM) {
	t.Helper()
	now := time.Now()
	for _, id := range []string{"a", "b", "c"} {
		require.Nil(t, m.Apply(makeRaftLog(t, CmdRegisterNode, CommandRegisterNode{
			NodeID: id, Address: id + ":1", FreeSpace: 1000, CreatedAt: now,
		})))
	}
	require.Nil(t, m.Apply(makeRaftLog(t, CmdCreateFile, CommandCreateFile{
		FileID: "file-1", FileName: "f.bin", ChunkIDs: []string{"chunk-1"}, FileSize: 10, CreatedAt: now,
	})))
	require.Nil(t, m.Apply(makeRaftLog(t, CmdCommitChunk, CommandCommitChunk{
		ChunkID: "chunk-1", NodeIDs: []string{"a", "b", "c"}, Checksum: []byte{1, 2, 3},
	})))
}

func readCloser(s string) io.ReadCloser { return io.NopCloser(strings.NewReader(s)) }

func TestGetChunk_ReturnsClone(t *testing.T) {
	m := newTestFSM(t)
	seedCommittedChunk(t, m)

	c, err := m.GetChunk("chunk-1")
	require.NoError(t, err)
	c.Replicas[0] = "x"
	c.Checksum[0] = 99
	c.Status = ChunkStatusLost

	again, err := m.GetChunk("chunk-1")
	require.NoError(t, err)
	assert.Equal(t, "a", again.Replicas[0])
	assert.Equal(t, byte(1), again.Checksum[0])
	assert.Equal(t, ChunkStatusComplete, again.Status)
}

func TestGetFileAndNode_ReturnClones(t *testing.T) {
	m := newTestFSM(t)
	seedCommittedChunk(t, m)

	f, err := m.GetFile("file-1")
	require.NoError(t, err)
	f.ChunkIDs[0] = "x"
	f.Status = FileStatusDeleted
	fresh, err := m.GetFile("file-1")
	require.NoError(t, err)
	assert.Equal(t, "chunk-1", fresh.ChunkIDs[0])
	assert.Equal(t, FileStatusCreating, fresh.Status)

	files, err := m.ListFiles("")
	require.NoError(t, err)
	files[0].ChunkIDs[0] = "y"
	byName, err := m.GetFileByName("f.bin")
	require.NoError(t, err)
	assert.Equal(t, "chunk-1", byName.ChunkIDs[0])

	chunks, err := m.GetFileChunks("file-1")
	require.NoError(t, err)
	chunks[0].Replicas[1] = "y"
	ck, err := m.GetChunk("chunk-1")
	require.NoError(t, err)
	assert.Equal(t, "b", ck.Replicas[1])

	n, err := m.GetNode("a")
	require.NoError(t, err)
	n.Address = "tampered"
	n2, err := m.GetNode("a")
	require.NoError(t, err)
	assert.Equal(t, "a:1", n2.Address)
}

func TestUpdateLastSeen_MutatesLiveEntry(t *testing.T) {
	m := newTestFSM(t)
	seedCommittedChunk(t, m)

	ts := time.Now().Add(time.Hour)
	require.NoError(t, m.UpdateLastSeen("a", ts))
	n, err := m.GetNode("a")
	require.NoError(t, err)
	assert.True(t, n.LastSeen.Equal(ts))
}

func TestSnapshot_IsolatedFromEvict(t *testing.T) {
	m := newTestFSM(t)
	seedCommittedChunk(t, m)

	snap, err := m.Snapshot()
	require.NoError(t, err)

	require.Nil(t, m.Apply(makeRaftLog(t, CmdEvictChunkFromNode, CommandEvictChunkFromNode{
		ChunkID: "chunk-1", NodeID: "a", EvictedAt: time.Now(),
	})))

	s := snap.(*MetadataFSMSnapshot)
	assert.Equal(t, []string{"a", "b", "c"}, s.ChunkRegistry["chunk-1"].Replicas)
	assert.Equal(t, 2, s.Version)

	ck, err := m.GetChunk("chunk-1")
	require.NoError(t, err)
	assert.Equal(t, []string{"b", "c"}, ck.Replicas)
}

func TestCommandIDs_Stable(t *testing.T) {
	want := map[MetadataCmdType]int{
		CmdRegisterNode: 0, CmdDeregisterNode: 1, CmdMarkNodeDead: 2, CmdMarkNodeAlive: 3,
		CmdUpdateNodeSpace: 4, CmdCreateFile: 5, CmdCommitFile: 6, CmdDeleteFile: 7,
		CmdCommitChunk: 8, CmdEvictChunkFromNode: 9, CmdMarkChunkLost: 10,
		CmdCreateRepairJob: 11, CmdUpdateRepairJob: 12, CmdAddChunkReplica: 13,
		CmdRegisterMetadataNode: 14, CmdDeregisterMetadataNode: 15,
	}
	for c, v := range want {
		assert.Equal(t, v, int(c))
	}
}

func TestRestore_VersionHandling(t *testing.T) {
	m := newTestFSM(t)
	require.Error(t, m.Restore(readCloser(`{"version": 3}`)))

	// A snapshot without a version field is treated as version 1.
	require.NoError(t, m.Restore(readCloser(`{}`)))
	require.NoError(t, m.Restore(readCloser(`{"version": 2}`)))
}
