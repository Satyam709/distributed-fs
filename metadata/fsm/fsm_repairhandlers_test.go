package fsm

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Repair Job Commands

func TestHandleCmdCreateRepairJob(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandCreateRepairJob
		wantErr    bool
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:  "create new job",
			setup: func(m *MetadataFSM) {},
			req: CommandCreateRepairJob{
				JobID:        "job-1",
				CreatedAt:    now,
				ChunkID:      "chunk-1",
				SourceNode:   "node-a",
				TargetNode:   "node-b",
				DeleteSource: false,
			},
			wantErr: false,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, err := m.GetRepairJob("job-1")
				require.NoError(t, err)
				assert.Equal(t, "chunk-1", j.ChunkID)
				assert.Equal(t, "node-a", j.SourceNodeID)
				assert.Equal(t, "node-b", j.TargetNodeID)
				assert.False(t, j.DeleteSource)
				assert.Equal(t, RepairStatusPending, j.Status)
				assert.Equal(t, uint64(0), j.Attempts)
				assert.Equal(t, now, j.CreatedAt)
				assert.Equal(t, now, j.UpdatedAt)
			},
		},
		{
			name: "reject duplicate job ID",
			setup: func(m *MetadataFSM) {
				seedRepairJob(t, m, "job-1")
			},
			req:     CommandCreateRepairJob{JobID: "job-1", CreatedAt: now},
			wantErr: true,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, _ := m.GetRepairJob("job-1")
				assert.Equal(t, RepairStatusPending, j.Status, "existing job must be untouched")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdCreateRepairJob(tc.req)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

func TestHandleCmdUpdateRepairJob(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name       string
		setup      func(*MetadataFSM)
		req        CommandUpdateRepairJob
		wantErr    error
		assertPost func(*testing.T, *MetadataFSM)
	}{
		{
			name:       "job does not exist",
			setup:      func(m *MetadataFSM) {},
			req:        CommandUpdateRepairJob{JobID: "ghost", Status: RepairStatusDone, UpdatedAt: baseTime},
			wantErr:    ErrJobNotFound,
			assertPost: func(t *testing.T, m *MetadataFSM) {},
		},
		{
			name:  "dispatch records DispatchedAt and keeps attempts",
			setup: func(m *MetadataFSM) { seedRepairJob(t, m, "job-1") },
			req: CommandUpdateRepairJob{
				JobID: "job-1", FromStatus: RepairStatusPending, Status: RepairStatusInProgress,
				DispatchedAt: baseTime, UpdatedAt: baseTime,
			},
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, _ := m.GetRepairJob("job-1")
				assert.Equal(t, RepairStatusInProgress, j.Status)
				assert.Equal(t, uint64(0), j.Attempts)
				assert.Equal(t, baseTime, j.DispatchedAt)
				assert.Equal(t, baseTime, j.UpdatedAt)
			},
		},
		{
			name: "becoming failed increments attempts from prior state",
			setup: func(m *MetadataFSM) {
				seedRepairJob(t, m, "job-2")
				m.repairJobRegistry["job-2"].Status = RepairStatusInProgress
				m.repairJobRegistry["job-2"].Attempts = 2
			},
			req: CommandUpdateRepairJob{
				JobID: "job-2", Status: RepairStatusFailed, UpdatedAt: baseTime,
				NextAttemptAt: baseTime.Add(8 * time.Second), Error: "source node unreachable",
			},
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, _ := m.GetRepairJob("job-2")
				assert.Equal(t, RepairStatusFailed, j.Status)
				assert.Equal(t, uint64(3), j.Attempts)
				assert.Equal(t, baseTime.Add(8*time.Second), j.NextAttemptAt)
				assert.Equal(t, "source node unreachable", j.Error)
			},
		},
		{
			name: "KeepAttempts fails a job without spending an attempt",
			setup: func(m *MetadataFSM) {
				seedRepairJob(t, m, "job-5")
				m.repairJobRegistry["job-5"].Attempts = 2
			},
			req: CommandUpdateRepairJob{
				JobID: "job-5", Status: RepairStatusFailed, UpdatedAt: baseTime,
				NextAttemptAt: baseTime.Add(time.Second), Error: "not dispatched in time", KeepAttempts: true,
			},
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, _ := m.GetRepairJob("job-5")
				assert.Equal(t, RepairStatusFailed, j.Status)
				assert.Equal(t, uint64(2), j.Attempts)
			},
		},
		{
			name: "failed to failed does not increment attempts",
			setup: func(m *MetadataFSM) {
				seedRepairJob(t, m, "job-3")
				m.repairJobRegistry["job-3"].Status = RepairStatusFailed
				m.repairJobRegistry["job-3"].Attempts = 1
			},
			req: CommandUpdateRepairJob{
				JobID: "job-3", Status: RepairStatusFailed, UpdatedAt: baseTime,
				NextAttemptAt: baseTime.Add(time.Minute),
			},
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, _ := m.GetRepairJob("job-3")
				assert.Equal(t, uint64(1), j.Attempts)
				assert.Equal(t, baseTime.Add(time.Minute), j.NextAttemptAt)
			},
		},
		{
			name: "retry replaces source and target",
			setup: func(m *MetadataFSM) {
				seedRepairJob(t, m, "job-4")
				m.repairJobRegistry["job-4"].Status = RepairStatusFailed
				m.repairJobRegistry["job-4"].SourceNodeID = "old-src"
				m.repairJobRegistry["job-4"].TargetNodeID = "old-dst"
			},
			req: CommandUpdateRepairJob{
				JobID: "job-4", FromStatus: RepairStatusFailed, Status: RepairStatusPending,
				SourceNode: "new-src", TargetNode: "new-dst", UpdatedAt: baseTime,
			},
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, _ := m.GetRepairJob("job-4")
				assert.Equal(t, RepairStatusPending, j.Status)
				assert.Equal(t, "new-src", j.SourceNodeID)
				assert.Equal(t, "new-dst", j.TargetNodeID)
			},
		},
		{
			name:  "FromStatus mismatch is rejected and leaves the job untouched",
			setup: func(m *MetadataFSM) { seedRepairJob(t, m, "job-5") },
			req: CommandUpdateRepairJob{
				JobID: "job-5", FromStatus: RepairStatusInProgress, Status: RepairStatusFailed,
				UpdatedAt: baseTime,
			},
			wantErr: ErrRepairJobConflict,
			assertPost: func(t *testing.T, m *MetadataFSM) {
				j, _ := m.GetRepairJob("job-5")
				assert.Equal(t, RepairStatusPending, j.Status)
				assert.Equal(t, uint64(0), j.Attempts)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := newTestFSM(t)
			tc.setup(m)

			err := m.handleCmdUpdateRepairJob(tc.req)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			tc.assertPost(t, m)
		})
	}
}

func TestHandleCmdPruneRepairJobs(t *testing.T) {
	cutoff := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	old, recent := cutoff.Add(-time.Second), cutoff.Add(time.Second)

	m := newTestFSM(t)
	seed := func(id string, status RepairStatus, updated time.Time) {
		seedRepairJob(t, m, id)
		m.repairJobRegistry[id].Status = status
		m.repairJobRegistry[id].UpdatedAt = updated
	}
	seed("old-done", RepairStatusDone, old)
	seed("old-abandoned", RepairStatusLost, old)
	seed("old-failed", RepairStatusFailed, old)
	seed("old-pending", RepairStatusPending, old)
	seed("recent-done", RepairStatusDone, recent)

	require.NoError(t, m.handleCmdPruneRepairJobs(CommandPruneRepairJobs{Before: cutoff}))

	for _, gone := range []string{"old-done", "old-abandoned"} {
		_, err := m.GetRepairJob(gone)
		assert.ErrorIs(t, err, ErrJobNotFound, gone)
	}
	for _, kept := range []string{"old-failed", "old-pending", "recent-done"} {
		_, err := m.GetRepairJob(kept)
		assert.NoError(t, err, kept)
	}
}

func TestActiveRepairCount(t *testing.T) {
	m := newTestFSM(t)
	for id, status := range map[string]RepairStatus{
		"p": RepairStatusPending, "i": RepairStatusInProgress, "f": RepairStatusFailed,
		"d": RepairStatusDone, "a": RepairStatusLost,
	} {
		seedRepairJob(t, m, id)
		m.repairJobRegistry[id].ChunkID = "chunk-1"
		m.repairJobRegistry[id].Status = status
	}
	seedRepairJob(t, m, "other")
	m.repairJobRegistry["other"].ChunkID = "chunk-2"

	assert.Equal(t, 2, m.ActiveRepairCount("chunk-1"))
	assert.Equal(t, 1, m.ActiveRepairCount("chunk-2"))
	assert.Equal(t, 0, m.ActiveRepairCount("chunk-3"))

	active := m.ActiveRepairJobs("chunk-1")
	require.Len(t, active, 2)
	assert.ElementsMatch(t, []string{"p", "i"}, []string{active[0].JobID, active[1].JobID})
}

func TestListChunkIDs_SortedByStatus(t *testing.T) {
	m := newTestFSM(t)
	seedFile(t, m, "f", "f.bin", []string{"c3", "c1", "c2", "c4"})
	m.chunkRegistry["c1"].Status = ChunkStatusComplete
	m.chunkRegistry["c3"].Status = ChunkStatusComplete
	m.chunkRegistry["c4"].Status = ChunkStatusLost

	assert.Equal(t, []string{"c1", "c3"}, m.ListChunkIDs(ChunkStatusComplete))
	assert.Equal(t, []string{"c2"}, m.ListChunkIDs(ChunkStatusAllocated))
	assert.Empty(t, m.ListChunkIDs("unknown"))
}

func TestGetJobsByStatus_OrderedByCreation(t *testing.T) {
	m := newTestFSM(t)
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	for i, id := range []string{"b", "a", "c"} {
		seedRepairJob(t, m, id)
		m.repairJobRegistry[id].CreatedAt = t0.Add(time.Duration(i) * time.Second)
	}
	jobs, err := m.GetJobsByStatus(RepairStatusPending)
	require.NoError(t, err)
	require.Len(t, jobs, 3)
	assert.Equal(t, []string{"b", "a", "c"}, []string{jobs[0].JobID, jobs[1].JobID, jobs[2].JobID})
}
