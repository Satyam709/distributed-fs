package fsm

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestChunkHealthCounts(t *testing.T) {
	m := newTestFSM(t)
	for _, id := range []string{"a1", "a2", "a3", "s1"} {
		seedNode(t, m, id, id+":1")
	}
	m.nodeRegistry["s1"].Status = NodeStatusSuspect
	seedNode(t, m, "dead", "dead:1")
	m.nodeRegistry["dead"].Status = NodeStatusDead
	seedNode(t, m, "drain", "drain:1")
	m.nodeRegistry["drain"].Status = NodeStatusDraining

	chunk := func(id string, status ChunkStatus, replicas ...string) {
		m.chunkRegistry[id] = &ChunkRecord{ChunkID: id, Status: status, Replicas: replicas}
	}
	chunk("allocated", ChunkStatusAllocated, "a1")
	chunk("deleting", ChunkStatusDeleting, "a1", "a2", "a3")
	chunk("lost", ChunkStatusLost)
	chunk("no-serving", ChunkStatusComplete, "dead", "drain", "gone")
	chunk("one-serving", ChunkStatusComplete, "a1", "dead")
	chunk("draining-third", ChunkStatusComplete, "a1", "a2", "drain")
	chunk("healthy", ChunkStatusComplete, "a1", "a2", "s1")
	chunk("over-replicated", ChunkStatusComplete, "a1", "a2", "a3", "s1")

	assert.Equal(t, ChunkHealth{
		Healthy:         2,
		UnderReplicated: 2,
		Lost:            2,
		Allocated:       1,
		Deleting:        1,
	}, m.ChunkHealthCounts(3))
}

func TestChunkHealthCounts_Empty(t *testing.T) {
	assert.Equal(t, ChunkHealth{}, newTestFSM(t).ChunkHealthCounts(3))
}
