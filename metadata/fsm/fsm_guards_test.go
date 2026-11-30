package fsm

import (
	"testing"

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
