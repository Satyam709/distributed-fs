package fsm

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Guards: conditions a command re-checks when applied, so a decision the
// leader took on state that has since changed cannot do damage.

func TestUpdateRepairJob_CountsDispatches(t *testing.T) {
	m := newTestFSM(t)
	applyOK(t, m, CmdCreateRepairJob, CommandCreateRepairJob{JobID: "j1", ChunkID: "c1", SourceNode: "a", TargetNode: "b", CreatedAt: gcT0})
	dispatch := func() {
		applyOK(t, m, CmdUpdateRepairJob, CommandUpdateRepairJob{
			JobID: "j1", FromStatus: RepairStatusPending, Status: RepairStatusInProgress, DispatchedAt: gcT0, UpdatedAt: gcT0,
		})
	}

	dispatch()
	j, err := m.GetRepairJob("j1")
	require.NoError(t, err)
	assert.Equal(t, uint64(1), j.Dispatches)

	// A failure and a retry keep the count; the next dispatch bumps it.
	applyOK(t, m, CmdUpdateRepairJob, CommandUpdateRepairJob{JobID: "j1", Status: RepairStatusFailed, UpdatedAt: gcT0})
	applyOK(t, m, CmdUpdateRepairJob, CommandUpdateRepairJob{JobID: "j1", Status: RepairStatusPending, TargetNode: "c", UpdatedAt: gcT0})
	j, _ = m.GetRepairJob("j1")
	assert.Equal(t, uint64(1), j.Dispatches)
	dispatch()
	j, _ = m.GetRepairJob("j1")
	assert.Equal(t, uint64(2), j.Dispatches)
}

func TestDeleteFile_OnlyIfCreating(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "done", []string{"c1"}, "a")
	applyOK(t, m, CmdCreateFile, CommandCreateFile{
		FileID: "up", FileName: "up.bin", ChunkIDs: []string{"c2"}, FileSize: 1, ChunkSize: 1, CreatedAt: gcT0,
	})

	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "done", UpdatedAt: gcT0, OnlyIfCreating: true})
	f, err := m.GetFile("done")
	require.NoError(t, err)
	assert.Equal(t, FileStatusComplete, f.Status, "a complete file is left alone")

	applyOK(t, m, CmdDeleteFile, CommandDeleteFile{FileID: "up", UpdatedAt: gcT0, OnlyIfCreating: true})
	_, err = m.GetFile("up")
	assert.ErrorIs(t, err, ErrFileNotFound, "a creating file is deleted")
}

func TestCommitChunk_RenewsUploadActivity(t *testing.T) {
	m := newTestFSM(t)
	seedNode(t, m, "a", "a:4000")
	applyOK(t, m, CmdCreateFile, CommandCreateFile{
		FileID: "up", FileName: "up.bin", ChunkIDs: []string{"c1", "c2"}, FileSize: 2, ChunkSize: 1, CreatedAt: gcT0,
	})
	commit := func(chunkID string, at time.Time) {
		applyOK(t, m, CmdCommitChunk, CommandCommitChunk{
			ChunkID: chunkID, FileID: "up", NodeIDs: []string{"a"}, Checksum: []byte("sum"), Size: 1, CommittedAt: at,
		})
	}

	commit("c1", gcT0.Add(50*time.Minute))
	f, err := m.GetFile("up")
	require.NoError(t, err)
	assert.Equal(t, gcT0.Add(50*time.Minute), f.UpdatedAt)
	assert.Empty(t, m.ExpiredUploads(gcT0.Add(30*time.Minute)), "active since the cutoff")
	assert.Equal(t, []string{"up"}, m.ExpiredUploads(gcT0.Add(51*time.Minute)))

	commit("c2", gcT0.Add(10*time.Minute)) // an older timestamp never moves it back
	f, _ = m.GetFile("up")
	assert.Equal(t, gcT0.Add(50*time.Minute), f.UpdatedAt)
}

func TestMarkNodeDead_ExpectStatus(t *testing.T) {
	m := newTestFSM(t)
	seedNode(t, m, "a", "a:4000")
	applyOK(t, m, CmdMarkNodeSuspect, CommandMarkNodeSuspect{NodeID: "a", UpdatedAt: gcT0})
	applyOK(t, m, CmdMarkNodeAlive, CommandMarkNodeAlive{NodeID: "a", UpdatedAt: gcT0}) // revived meanwhile

	applyOK(t, m, CmdMarkNodeDead, CommandMarkNodeDead{NodeID: "a", UpdatedAt: gcT0, ExpectStatus: NodeStatusSuspect})
	n, err := m.GetNode("a")
	require.NoError(t, err)
	assert.Equal(t, NodeStatusAlive, n.Status, "the node is no longer in the status the decision saw")

	applyOK(t, m, CmdMarkNodeDead, CommandMarkNodeDead{NodeID: "a", UpdatedAt: gcT0, ExpectStatus: NodeStatusAlive})
	n, _ = m.GetNode("a")
	assert.Equal(t, NodeStatusDead, n.Status)
}

func TestEvict_RequireDurableAtLeast(t *testing.T) {
	m := newTestFSM(t)
	gcCompleteFile(t, m, "f1", []string{"c1"}, "a", "b", "c", "d")
	applyOK(t, m, CmdDeregisterNode, CommandDeregisterNode{NodeID: "d", UpdatedAt: gcT0})
	applyOK(t, m, CmdMarkNodeDead, CommandMarkNodeDead{NodeID: "c", UpdatedAt: gcT0})

	// Without d only a and b serve: fewer than 3.
	err := applyErr(t, m, CmdEvictChunkFromNode, CommandEvictChunkFromNode{
		ChunkID: "c1", NodeID: "d", EvictedAt: gcT0, RequireDurableAtLeast: 3,
	})
	require.ErrorIs(t, err, ErrEvictUnderReplicates)
	ck, _ := m.GetChunk("c1")
	assert.Equal(t, []string{"a", "b", "c", "d"}, ck.Replicas, "the refused evict changes nothing")

	// The evicted node itself never counts, even when it serves.
	err = applyErr(t, m, CmdEvictChunkFromNode, CommandEvictChunkFromNode{
		ChunkID: "c1", NodeID: "a", EvictedAt: gcT0, RequireDurableAtLeast: 2,
	})
	require.ErrorIs(t, err, ErrEvictUnderReplicates)

	applyOK(t, m, CmdEvictChunkFromNode, CommandEvictChunkFromNode{
		ChunkID: "c1", NodeID: "d", EvictedAt: gcT0, RequireDurableAtLeast: 2,
	})
	ck, _ = m.GetChunk("c1")
	assert.Equal(t, []string{"a", "b", "c"}, ck.Replicas)
}
