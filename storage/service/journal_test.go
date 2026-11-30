package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestJournal_NetsAddThenRemove(t *testing.T) {
	j := NewJournal()
	j.ChunkAdded("c2")
	j.ChunkAdded("c1")
	j.ChunkAdded("c1")
	j.ChunkAdded("c3")
	j.ChunkRemoved("c3")
	j.ChunkRemoved("c4")
	j.ChunkRemoved("c4")

	added, removed := j.Drain()
	assert.Equal(t, []string{"c1", "c2"}, added, "sorted and deduplicated")
	assert.Equal(t, []string{"c3", "c4"}, removed, "an add followed by a remove nets to remove")

	added, removed = j.Drain()
	assert.Empty(t, added, "drain empties the journal")
	assert.Empty(t, removed)
}

func TestJournal_RemoveThenAddNetsToAdd(t *testing.T) {
	j := NewJournal()
	j.ChunkRemoved("c1")
	j.ChunkAdded("c1")

	added, removed := j.Drain()
	assert.Equal(t, []string{"c1"}, added)
	assert.Empty(t, removed)
}

func TestJournal_RestoreAfterFailure(t *testing.T) {
	j := NewJournal()
	j.ChunkAdded("c1")
	j.ChunkRemoved("c2")
	added, removed := j.Drain()

	// Changes made while the failed heartbeat was in flight are newer than
	// the restored ones and must win.
	j.ChunkRemoved("c1")
	j.ChunkAdded("c3")
	j.Restore(added, removed)

	added, removed = j.Drain()
	assert.Equal(t, []string{"c3"}, added)
	assert.Equal(t, []string{"c1", "c2"}, removed)
}

func TestJournal_ChunkAbsentDefersToPendingChange(t *testing.T) {
	j := NewJournal()
	j.ChunkAdded("c1") // re-committed after a delete found it missing
	j.ChunkAbsent("c1")
	j.ChunkAbsent("c2")

	added, removed := j.Drain()
	assert.Equal(t, []string{"c1"}, added)
	assert.Equal(t, []string{"c2"}, removed)
}
