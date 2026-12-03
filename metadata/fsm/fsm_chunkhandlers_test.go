package fsm

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunk Commands

func TestHandleCmdCommitChunk(t *testing.T) {
	checksum := []byte{0xDE, 0xAD}

	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandCommitChunk
		wantErr    bool
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:       "chunk does not exist",
			setup:      func(m *MetadataFSM) {},
			req:        CommandCommitChunk{ChunkID: "ghost", NodeIDs: []string{"n1"}, Checksum: checksum},
			wantErr:    true,
			assertPost: func(t *testing.T, m *MetadataFSM) {},
		},
		{
			name: "successful first commit",
			setup: func(m *MetadataFSM) {
				seedNode(t, m, "n1", "n1:1")
				seedNode(t, m, "n2", "n2:1")
				seedFile(t, m, "f1", "a.bin", []string{"ck-1"})
			},
			req:     CommandCommitChunk{ChunkID: "ck-1", FileID: "f1", NodeIDs: []string{"n1", "n2"}, Checksum: checksum},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				c, _ := m.GetChunk("ck-1")
				assert.Equal(t, ChunkStatusComplete, c.Status)
				assert.Equal(t, checksum, c.Checksum)
				assert.Equal(t, []string{"n1", "n2"}, c.Replicas)
			},
		},
		{
			name: "reject re-commit with a different checksum",
			setup: func(m *MetadataFSM) {
				seedNode(t, m, "n3", "n3:1")
				seedFile(t, m, "f1", "a.bin", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Status = ChunkStatusComplete
				m.chunkRegistry["ck-1"].Checksum = checksum
			},
			req:     CommandCommitChunk{ChunkID: "ck-1", FileID: "f1", NodeIDs: []string{"n3"}, Checksum: []byte{0xBE, 0xEF}},
			wantErr: true,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				// replicas must remain unchanged
				c, _ := m.GetChunk("ck-1")
				assert.NotContains(t, c.Replicas, "n3")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdCommitChunk(tc.req)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

func TestHandleCmdEvictChunkFromNode(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandEvictChunkFromNode
		wantErr    bool
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:  "chunk does not exist",
			setup: func(m *MetadataFSM) {},
			req: CommandEvictChunkFromNode{
				ChunkID: "ghost", NodeID: "n1", EvictedAt: now, Reason: "test",
			},
			wantErr:    true,
			assertPost: func(t *testing.T, m *MetadataFSM) {},
		},
		{
			name: "node not in replicas is a no-op",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "f1", "b.bin", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Replicas = []string{"n1", "n2"}
			},
			req: CommandEvictChunkFromNode{
				ChunkID: "ck-1", NodeID: "n3", EvictedAt: now, Reason: "test",
			},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				c, _ := m.GetChunk("ck-1")
				assert.Len(t, c.Replicas, 2, "replicas must be unchanged")
			},
		},
		{
			name: "evict first replica",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "f1", "b.bin", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Replicas = []string{"n1", "n2", "n3"}
			},
			req: CommandEvictChunkFromNode{
				ChunkID: "ck-1", NodeID: "n1", EvictedAt: now, Reason: "disk-fail",
			},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				c, _ := m.GetChunk("ck-1")
				assert.Equal(t, []string{"n2", "n3"}, c.Replicas)
				assert.NotContains(t, c.Replicas, "n1")
			},
		},
		{
			name: "evict last replica",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "f1", "b.bin", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Replicas = []string{"n1", "n2", "n3"}
			},
			req: CommandEvictChunkFromNode{
				ChunkID: "ck-1", NodeID: "n3", EvictedAt: now, Reason: "decom",
			},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				c, _ := m.GetChunk("ck-1")
				assert.Equal(t, []string{"n1", "n2"}, c.Replicas)
			},
		},
		{
			name: "evict sole replica leaves empty slice",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "f1", "b.bin", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Replicas = []string{"n1"}
			},
			req: CommandEvictChunkFromNode{
				ChunkID: "ck-1", NodeID: "n1", EvictedAt: now, Reason: "test",
			},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				c, _ := m.GetChunk("ck-1")
				assert.Empty(t, c.Replicas)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdEvictChunkFromNode(tc.req)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

func TestHandleCmdMarkChunkLost(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandMarkChunkLost
		wantErr    bool
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:       "chunk does not exist",
			setup:      func(m *MetadataFSM) {},
			req:        CommandMarkChunkLost{ChunkID: "ghost"},
			wantErr:    true,
			assertPost: func(t *testing.T, m *MetadataFSM) {},
		},
		{
			name: "mark allocated chunk as lost",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "f1", "c.bin", []string{"ck-1"})
			},
			req:     CommandMarkChunkLost{ChunkID: "ck-1"},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				c, _ := m.GetChunk("ck-1")
				assert.Equal(t, ChunkStatusLost, c.Status)
			},
		},
		{
			name: "mark complete chunk as lost",
			setup: func(m *MetadataFSM) {
				seedFile(t, m, "f1", "c.bin", []string{"ck-1"})
				m.chunkRegistry["ck-1"].Status = ChunkStatusComplete
			},
			req:     CommandMarkChunkLost{ChunkID: "ck-1"},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				c, _ := m.GetChunk("ck-1")
				assert.Equal(t, ChunkStatusLost, c.Status)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdMarkChunkLost(tc.req)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

// Idempotent / validated CommitChunk

// seedCommitFixture registers nodes a,b,c (addresses "<id>:1") and a file
// "f1" with the single chunk "chunk-1".
func seedCommitFixture(t *testing.T, m *MetadataFSM) {
	t.Helper()
	for _, id := range []string{"a", "b", "c"} {
		seedNode(t, m, id, id+":1")
	}
	seedFile(t, m, "f1", "a.bin", []string{"chunk-1"})
}

func TestCommitChunk_IdempotentSameChecksum(t *testing.T) {
	m := newTestFSM(t)
	seedCommitFixture(t, m)
	sum := []byte{1, 2, 3}

	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"a", "b"}, Checksum: sum,
	}))
	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"b", "c"}, Checksum: sum,
	}))

	c, err := m.GetChunk("chunk-1")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, c.Replicas)
	assert.Equal(t, ChunkStatusComplete, c.Status)
}

func TestCommitChunk_RejectsDifferentChecksum(t *testing.T) {
	m := newTestFSM(t)
	seedCommitFixture(t, m)

	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"a", "b"}, Checksum: []byte{1},
	}))
	err := m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"c"}, Checksum: []byte{2},
	})
	require.ErrorIs(t, err, ErrCommitConflict)

	c, _ := m.GetChunk("chunk-1")
	assert.Equal(t, []string{"a", "b"}, c.Replicas)
	assert.Equal(t, []byte{1}, c.Checksum)
}

func TestCommitChunk_RecordsSize(t *testing.T) {
	m := newTestFSM(t)
	seedCommitFixture(t, m)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"a"}, Checksum: []byte{1},
		Size: 4096, CommittedAt: at,
	}))

	c, err := m.GetChunk("chunk-1")
	require.NoError(t, err)
	assert.Equal(t, int64(4096), c.Size)
	assert.True(t, at.Equal(c.CommittedAt))

	// A retried commit must not move CommittedAt.
	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"b"}, Checksum: []byte{1},
		Size: 4096, CommittedAt: at.Add(time.Hour),
	}))
	c, _ = m.GetChunk("chunk-1")
	assert.True(t, at.Equal(c.CommittedAt))
}

func TestCommitChunk_RejectsWrongFile(t *testing.T) {
	m := newTestFSM(t)
	seedCommitFixture(t, m)

	err := m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "other-file", NodeIDs: []string{"a"}, Checksum: []byte{1},
	})
	require.ErrorIs(t, err, ErrChunkFileMismatch)

	c, _ := m.GetChunk("chunk-1")
	assert.Equal(t, ChunkStatusAllocated, c.Status)
}

func TestCommitChunk_UnknownNodeDropped(t *testing.T) {
	m := newTestFSM(t)
	seedCommitFixture(t, m)

	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"10.9.9.9:1"}, Checksum: []byte{1},
	}))

	c, _ := m.GetChunk("chunk-1")
	assert.Empty(t, c.Replicas)
}

func TestCommitChunk_ResolvesAddresses(t *testing.T) {
	m := newTestFSM(t)
	seedCommitFixture(t, m)

	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "chunk-1", FileID: "f1", NodeIDs: []string{"b:1", "a", "a:1"}, Checksum: []byte{1},
	}))

	c, _ := m.GetChunk("chunk-1")
	assert.Equal(t, []string{"b", "a"}, c.Replicas)
}

func TestReplicaView_Classification(t *testing.T) {
	m := newTestFSM(t)
	for _, st := range []NodeStatus{NodeStatusAlive, NodeStatusSuspect, NodeStatusDead, NodeStatusDraining} {
		id := string(st)
		seedNode(t, m, id, id+":4000")
		m.nodeRegistry[id].Status = st
	}
	seedFile(t, m, "f1", "f1.bin", []string{"c1"})
	m.chunkRegistry["c1"].Replicas = []string{"alive", "suspect", "dead", "draining", "unregistered"}

	view, err := m.ReplicaView("c1")
	require.NoError(t, err)

	ids := func(nodes []NodeEntry) []string {
		out := make([]string, 0, len(nodes))
		for _, n := range nodes {
			out = append(out, n.NodeID)
		}
		return out
	}
	assert.Equal(t, []string{"alive", "suspect"}, ids(view.Serving))
	assert.Equal(t, []string{"alive", "suspect", "draining"}, ids(view.Sources))
	assert.Equal(t, 2, view.Durable)
	assert.Equal(t, []string{"draining"}, ids(view.Draining()))

	locs, err := m.GetChunkLocations("c1")
	require.NoError(t, err)
	assert.Equal(t, view.Serving, locs, "read paths see exactly the serving replicas")

	_, err = m.ReplicaView("ghost")
	assert.ErrorIs(t, err, ErrChunkNotFound)
}

func TestCommitChunk_RejectsBelowMinReplicas(t *testing.T) {
	m := newTestFSM(t)
	seedNode(t, m, "a", "a:1")
	seedFile(t, m, "f1", "a.bin", []string{"ck-1"})

	err := m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "ck-1", FileID: "f1", NodeIDs: []string{"a"}, Checksum: []byte{1}, MinReplicas: 2,
	})

	require.ErrorIs(t, err, ErrTooFewReplicas)
	c, _ := m.GetChunk("ck-1")
	assert.Equal(t, ChunkStatusAllocated, c.Status)
	assert.Empty(t, c.Replicas)
	assert.Empty(t, c.Checksum)
}

func TestCommitChunk_MinReplicasIgnoredOnRecommit(t *testing.T) {
	m := newTestFSM(t)
	for _, id := range []string{"a", "b", "c"} {
		seedNode(t, m, id, id+":1")
	}
	seedFile(t, m, "f1", "a.bin", []string{"ck-1"})
	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "ck-1", FileID: "f1", NodeIDs: []string{"a", "b"}, Checksum: []byte{1}, MinReplicas: 2,
	}))

	require.NoError(t, m.handleCmdCommitChunk(CommandCommitChunk{
		ChunkID: "ck-1", FileID: "f1", NodeIDs: []string{"c"}, Checksum: []byte{1}, MinReplicas: 2,
	}))

	c, _ := m.GetChunk("ck-1")
	assert.Equal(t, ChunkStatusComplete, c.Status)
	assert.Equal(t, []string{"a", "b", "c"}, c.Replicas)
}
