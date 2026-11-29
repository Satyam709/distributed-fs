package fsm

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Commands and rules the block-report reconciler relies on.

func markDead(t *testing.T, m *MetadataFSM, nodeID string) {
	t.Helper()
	applyOK(t, m, CmdMarkNodeDead, CommandMarkNodeDead{NodeID: nodeID, UpdatedAt: gcT0})
}

func TestMarkChunkRecovered_LostWithReplicaBecomesComplete(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")
	evict(t, m, "c1", "a")
	applyOK(t, m, CmdMarkChunkLost, CommandMarkChunkLost{ChunkID: "c1"})

	applyOK(t, m, CmdAddChunkReplica, CommandAddChunkReplica{ChunkID: "c1", NodeID: "a"})
	applyOK(t, m, CmdMarkChunkRecovered, CommandMarkChunkRecovered{ChunkID: "c1"})

	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, ChunkStatusComplete, ck.Status)
	assert.Equal(t, []string{"a"}, ck.Replicas)
	assert.Equal(t, []byte("sum"), ck.Checksum, "the original checksum is kept")
}

func TestMarkChunkRecovered_LeavesOtherChunksAlone(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"lost"}, "a")
	evict(t, m, "lost", "a")
	applyOK(t, m, CmdMarkChunkLost, CommandMarkChunkLost{ChunkID: "lost"})
	applyOK(t, m, CmdCreateFile, CommandCreateFile{
		FileID: "f2", FileName: "f2.bin", ChunkIDs: []string{"alloc"}, FileSize: 1, ChunkSize: 1, CreatedAt: gcT0,
	})
	gcCompleteFile(t, m, "f3", []string{"gone"}, "a")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f3", UpdatedAt: gcT0})

	for id, want := range map[string]ChunkStatus{
		"lost":  ChunkStatusLost, // no replica: still nothing to serve
		"alloc": ChunkStatusAllocated,
		"gone":  ChunkStatusDeleting,
	} {
		applyOK(t, m, CmdMarkChunkRecovered, CommandMarkChunkRecovered{ChunkID: id})
		ck, err := m.GetChunk(id)
		require.NoError(t, err)
		assert.Equal(t, want, ck.Status, id)
	}

	err := applyErr(t, m, CmdMarkChunkRecovered, CommandMarkChunkRecovered{ChunkID: "ghost"})
	assert.ErrorIs(t, err, ErrChunkNotFound)
}

func TestCommitChunk_DropsDeadNodesFromCompleteUnion(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")
	seedNode(t, m, "dead", "10.0.0.9:4000")
	markDead(t, m, "dead")

	// A retried commit naming a node that already died, by ID and by address.
	applyOK(t, m, CmdCommitChunk, CommandCommitChunk{
		ChunkID: "c1", FileID: "f1", NodeIDs: []string{"a", "dead", "10.0.0.9:4000"},
		Checksum: []byte("sum"), Size: 1, CommittedAt: gcT0,
	})

	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, ck.Replicas, "a dead node is never listed again")
}

func TestCommitChunk_DropsDeadNodesFromDeletingMerge(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a")
	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "f1", UpdatedAt: gcT0})
	seedNode(t, m, "dead", "10.0.0.9:4000")
	markDead(t, m, "dead")

	err := applyErr(t, m, CmdCommitChunk, CommandCommitChunk{
		ChunkID: "c1", FileID: "f1", NodeIDs: []string{"dead", "10.0.0.9:4000"},
		Checksum: []byte("sum"), Size: 1, CommittedAt: gcT0,
	})
	require.ErrorIs(t, err, ErrFileNotFound)

	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, ck.Replicas)
	assert.Empty(t, m.DeletionsForNode("dead", 10), "the dead node's copy goes through its block report instead")

	evict(t, m, "c1", "a")
	_, err = m.GetChunk("c1")
	assert.ErrorIs(t, err, ErrChunkNotFound, "the chunk is still purged with its last live replica")
}

func TestCommitChunk_AddressResolutionSkipsDeadNode(t *testing.T) {
	m := newTestFSM(t)
	// The node re-registered under a new ID at the same address; the old
	// entry is dead and sorts first.
	seedNode(t, m, "a-old", "10.0.0.1:4000")
	markDead(t, m, "a-old")
	seedNode(t, m, "b-new", "10.0.0.1:4000")
	applyOK(t, m, CmdCreateFile, CommandCreateFile{
		FileID: "f1", FileName: "f1.bin", ChunkIDs: []string{"c1"}, FileSize: 1, ChunkSize: 1, CreatedAt: gcT0,
	})

	applyOK(t, m, CmdCommitChunk, CommandCommitChunk{
		ChunkID: "c1", FileID: "f1", NodeIDs: []string{"10.0.0.1:4000"},
		Checksum: []byte("sum"), Size: 1, CommittedAt: gcT0,
	})

	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"b-new"}, ck.Replicas)
}
