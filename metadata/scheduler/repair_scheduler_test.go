package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

var t0 = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

// fakeClock is a manually advanced clock.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// recordingProposer records every proposed command and applies it to a real
// FSM, so the scheduler observes the effects of its own proposals.
type recordingProposer struct {
	fsm *fsm.MetadataFSM

	mu       sync.Mutex
	leader   bool
	proposed []fsm.MetadataCommand
	failNext map[fsm.MetadataCmdType]int // proposals of a type to reject unapplied
	// beforeApply, when set, runs before each proposal is applied: it
	// stands in for entries committed between a decision and its proposal.
	beforeApply func(fsm.MetadataCommand)
}

var errInjected = errors.New("injected proposal failure")

// failOnce makes the next proposal of typ fail without being applied.
func (p *recordingProposer) failOnce(typ fsm.MetadataCmdType) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failNext == nil {
		p.failNext = map[fsm.MetadataCmdType]int{}
	}
	p.failNext[typ]++
}

func (p *recordingProposer) IsLeader() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.leader
}

func (p *recordingProposer) Propose(cmd fsm.MetadataCommand) error {
	p.mu.Lock()
	if p.failNext[cmd.Type] > 0 {
		p.failNext[cmd.Type]--
		p.mu.Unlock()
		return errInjected
	}
	p.proposed = append(p.proposed, cmd)
	hook := p.beforeApply
	p.mu.Unlock()
	if hook != nil {
		hook(cmd)
	}
	return applyCommand(p.fsm, cmd)
}

// ofType returns the proposed commands of the given type, in order.
func (p *recordingProposer) ofType(typ fsm.MetadataCmdType) []fsm.MetadataCommand {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []fsm.MetadataCommand
	for _, c := range p.proposed {
		if c.Type == typ {
			out = append(out, c)
		}
	}
	return out
}

func (p *recordingProposer) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.proposed)
}

func (p *recordingProposer) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.proposed = nil
}

func applyCommand(m *fsm.MetadataFSM, cmd fsm.MetadataCommand) error {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	if out := m.Apply(&raft.Log{Data: raw}); out != nil {
		if e, ok := out.(error); ok {
			return e
		}
	}
	return nil
}

type harness struct {
	t     *testing.T
	fsm   *fsm.MetadataFSM
	clock *fakeClock
	prop  *recordingProposer
	rs    *RepairScheduler
}

func testConfig(clock *fakeClock) SchedulerConfig {
	return SchedulerConfig{
		ReplicationFactor: 3,
		MaxAttempts:       8,
		TickInterval:      5 * time.Second,
		JobTimeout:        2 * time.Minute,
		RescanInterval:    60 * time.Second,
		DoneRetention:     time.Hour,
		Now:               clock.Now,
	}
}

// newHarness builds a leader scheduler over a fresh FSM with alive nodes
// a, b, c and d (d has the most free space, a the least).
func newHarness(t *testing.T) *harness {
	t.Helper()
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	clock := &fakeClock{now: t0}
	prop := &recordingProposer{fsm: m, leader: true}
	h := &harness{
		t:     t,
		fsm:   m,
		clock: clock,
		prop:  prop,
		rs: NewRepairScheduler(prop, m,
			placement.LeastLoadedStrategy{}, placement.MostFreeSpaceStrategy{}, testConfig(clock)),
	}
	for i, id := range []string{"a", "b", "c", "d"} {
		h.apply(fsm.CmdRegisterNode, fsm.CommandRegisterNode{
			NodeID: id, Address: id + ":4000", FreeSpace: uint64(1000 * (i + 1)), CreatedAt: t0,
		})
	}
	return h
}

func (h *harness) apply(typ fsm.MetadataCmdType, payload any) {
	h.t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(h.t, err)
	require.NoError(h.t, applyCommand(h.fsm, fsm.MetadataCommand{Type: typ, Payload: raw}))
}

// completeChunk creates a one-chunk file whose chunk is committed on replicas.
func (h *harness) completeChunk(chunkID string, replicas ...string) {
	h.t.Helper()
	h.apply(fsm.CmdCreateFile, fsm.CommandCreateFile{
		FileID: "file-" + chunkID, FileName: chunkID + ".bin", ChunkIDs: []string{chunkID},
		FileSize: 1, ChunkSize: 1, CreatedAt: t0,
	})
	h.apply(fsm.CmdCommitChunk, fsm.CommandCommitChunk{
		ChunkID: chunkID, FileID: "file-" + chunkID, NodeIDs: replicas,
		Checksum: []byte("sum"), Size: 1, CommittedAt: t0,
	})
}

func (h *harness) killNode(id string) {
	h.t.Helper()
	h.apply(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: id, UpdatedAt: t0})
}

func (h *harness) drainNode(id string) {
	h.t.Helper()
	h.apply(fsm.CmdDeregisterNode, fsm.CommandDeregisterNode{NodeID: id, UpdatedAt: t0})
}

func (h *harness) replicas(chunkID string) []string {
	h.t.Helper()
	ck, err := h.fsm.GetChunk(chunkID)
	require.NoError(h.t, err)
	return ck.Replicas
}

func (h *harness) createJob(jobID, chunkID, source, target string) {
	h.t.Helper()
	h.apply(fsm.CmdCreateRepairJob, fsm.CommandCreateRepairJob{
		JobID: jobID, ChunkID: chunkID, SourceNode: source, TargetNode: target, CreatedAt: t0,
	})
}

func (h *harness) setJob(jobID string, upd fsm.CommandUpdateRepairJob) {
	h.t.Helper()
	upd.JobID = jobID
	h.apply(fsm.CmdUpdateRepairJob, upd)
}

// failJobTimes drives a job through n dispatch → failure cycles.
func (h *harness) failJobTimes(jobID string, n int) {
	h.t.Helper()
	for range n {
		h.setJob(jobID, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusInProgress, DispatchedAt: t0, UpdatedAt: t0})
		h.setJob(jobID, fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusFailed, NextAttemptAt: t0, UpdatedAt: t0})
	}
}

func (h *harness) job(jobID string) fsm.RepairJob {
	h.t.Helper()
	j, err := h.fsm.GetRepairJob(jobID)
	require.NoError(h.t, err)
	return j
}

// plan requests a repair of chunkID and runs the tick that plans it.
func (h *harness) plan(chunkID string) {
	h.t.Helper()
	h.rs.RequestRepair(chunkID)
	h.rs.Tick()
}

// reportOf is the report a storage node sends for jobID's current dispatch.
func (h *harness) reportOf(jobID string, success bool, errMsg string) RepairReport {
	h.t.Helper()
	return reportFor(h.job(jobID), success, errMsg)
}

// reportFor is the report a storage node sends for job as dispatched.
func reportFor(job fsm.RepairJob, success bool, errMsg string) RepairReport {
	return RepairReport{
		JobID:         job.JobID,
		TargetNodeID:  job.TargetNodeID,
		DispatchToken: job.Dispatches,
		Success:       success,
		Error:         errMsg,
	}
}

func (h *harness) activeTargets(chunkID string) []string {
	var out []string
	for _, j := range h.fsm.ActiveRepairJobs(chunkID) {
		out = append(out, j.TargetNodeID)
	}
	return out
}

func decode[T any](t *testing.T, cmd fsm.MetadataCommand) T {
	t.Helper()
	var v T
	require.NoError(t, json.Unmarshal(cmd.Payload, &v))
	return v
}

// ---------------------------------------------------------------------------
// Scheduling
// ---------------------------------------------------------------------------

func TestSchedule_DeficitAccountsForActiveJobs(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.createJob("existing", "c1", "a", "b")

	h.plan("c1")

	created := h.prop.ofType(fsm.CmdCreateRepairJob)
	require.Len(t, created, 1)
	job := decode[fsm.CommandCreateRepairJob](t, created[0])
	assert.Equal(t, "a", job.SourceNode)
	assert.NotContains(t, []string{"a", "b"}, job.TargetNode)
	assert.Equal(t, t0, job.CreatedAt)
}

func TestSchedule_FullyReplicatedIsNoop(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c")

	h.plan("c1")
	h.plan("missing")

	assert.Zero(t, h.prop.count())
}

func TestSchedule_IgnoresIncompleteChunks(t *testing.T) {
	h := newHarness(t)
	h.apply(fsm.CmdCreateFile, fsm.CommandCreateFile{
		FileID: "f", FileName: "f.bin", ChunkIDs: []string{"c1"}, FileSize: 1, ChunkSize: 1, CreatedAt: t0,
	})

	h.plan("c1")

	assert.Zero(t, h.prop.count(), "an allocated chunk has no replicas yet and must not be marked lost")
}

func TestSchedule_NoLiveReplicasMarksChunkLost(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.killNode("a")

	h.plan("c1")

	assert.Len(t, h.prop.ofType(fsm.CmdMarkChunkLost), 1)
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))
	ck, err := h.fsm.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, fsm.ChunkStatusLost, ck.Status)
}

func TestTriggerRepair_EvictsDeadNodeAndSchedules(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c")
	h.killNode("c")

	h.rs.TriggerRepair("c")

	require.Len(t, h.prop.ofType(fsm.CmdEvictChunkFromNode), 1)
	ck, err := h.fsm.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, ck.Replicas)
	assert.Equal(t, []string{"d"}, h.activeTargets("c1"))
}

// ---------------------------------------------------------------------------
// Dispatch
// ---------------------------------------------------------------------------

func TestDispatch_MarksInProgressOnce(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.createJob("j1", "c1", "a", "b")

	first := h.rs.DispatchForNode("a")
	require.Len(t, first, 1)
	assert.Equal(t, "j1", first[0].JobID)
	assert.Equal(t, fsm.RepairStatusInProgress, first[0].Status)

	job := h.job("j1")
	assert.Equal(t, fsm.RepairStatusInProgress, job.Status)
	assert.Equal(t, t0, job.DispatchedAt)

	assert.Empty(t, h.rs.DispatchForNode("a"))
	assert.Empty(t, h.rs.DispatchForNode("b"), "jobs are dispatched to their source only")
}

func TestDispatch_BoundedPerHeartbeat(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	for i := range maxDispatchPerHeartbeat + 3 {
		h.createJob("j"+string(rune('A'+i)), "c1", "a", "b")
	}

	assert.Len(t, h.rs.DispatchForNode("a"), maxDispatchPerHeartbeat)
	assert.Len(t, h.rs.DispatchForNode("a"), 3)
}

func TestDispatch_TokenMatchesFSM(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")

	got := h.rs.DispatchForNode("a")
	require.Len(t, got, 1)
	j := got[0]
	assert.Equal(t, h.job(j.JobID).Dispatches, j.Dispatches)

	h.prop.reset()
	require.NoError(t, h.rs.OnJobComplete(RepairReport{
		JobID: j.JobID, TargetNodeID: j.TargetNodeID, DispatchToken: j.Dispatches, Success: true,
	}))
	assert.Len(t, h.prop.ofType(fsm.CmdAddChunkReplica), 1,
		"a report echoing the dispatched token is credited")
}

// ---------------------------------------------------------------------------
// Tick: timeouts, retries, abandons, rescan, prune
// ---------------------------------------------------------------------------

func TestTick_TimesOutInProgress(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")

	now := t0.Add(2*time.Minute + time.Second)
	h.clock.Set(now)
	h.rs.Tick()

	job := h.job("j1")
	assert.Equal(t, fsm.RepairStatusFailed, job.Status)
	assert.Equal(t, uint64(1), job.Attempts)
	assert.Equal(t, now.Add(2*time.Second), job.NextAttemptAt)
}

func TestTick_DoesNotTimeOutRecentDispatch(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")

	h.clock.Set(t0.Add(time.Minute))
	h.rs.Tick()

	assert.Equal(t, fsm.RepairStatusInProgress, h.job("j1").Status)
}

func TestTick_RetriesFailedAfterBackoff(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.failJobTimes("j1", 1)
	h.killNode("a") // the old source is gone; b must take over
	h.killNode("c") // and so is the old target

	h.clock.Set(t0.Add(time.Second))
	h.rs.Tick()

	job := h.job("j1")
	assert.Equal(t, fsm.RepairStatusPending, job.Status)
	assert.Equal(t, "b", job.SourceNodeID)
	assert.Equal(t, "d", job.TargetNodeID)
	assert.Equal(t, uint64(1), job.Attempts)
}

func TestTick_WaitsForBackoff(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.setJob("j1", fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusInProgress, UpdatedAt: t0})
	h.setJob("j1", fsm.CommandUpdateRepairJob{
		Status: fsm.RepairStatusFailed, NextAttemptAt: t0.Add(time.Minute), UpdatedAt: t0,
	})

	h.rs.Tick()

	assert.Equal(t, fsm.RepairStatusFailed, h.job("j1").Status)
}

func TestTick_ClosesFailedJobWhenNoLongerNeeded(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c")
	h.createJob("j1", "c1", "a", "d")
	h.failJobTimes("j1", 1)

	h.clock.Set(t0.Add(time.Second))
	h.rs.Tick()

	assert.Equal(t, fsm.RepairStatusDone, h.job("j1").Status)
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))
}

func TestTick_AbandonsAfterMaxAttempts(t *testing.T) {
	t.Run("live replicas remain", func(t *testing.T) {
		h := newHarness(t)
		h.completeChunk("c1", "a", "b")
		h.createJob("j1", "c1", "a", "c")
		h.failJobTimes("j1", 8)
		require.Equal(t, uint64(8), h.job("j1").Attempts)

		h.rs.Tick()

		assert.Equal(t, fsm.RepairStatusLost, h.job("j1").Status)
		assert.Empty(t, h.prop.ofType(fsm.CmdMarkChunkLost))
	})

	t.Run("no live replicas", func(t *testing.T) {
		h := newHarness(t)
		h.completeChunk("c1", "a")
		h.createJob("j1", "c1", "a", "c")
		h.failJobTimes("j1", 8)
		h.killNode("a")

		h.rs.Tick()

		assert.Equal(t, fsm.RepairStatusLost, h.job("j1").Status)
		assert.Len(t, h.prop.ofType(fsm.CmdMarkChunkLost), 1)
		ck, err := h.fsm.GetChunk("c1")
		require.NoError(t, err)
		assert.Equal(t, fsm.ChunkStatusLost, ck.Status)
	})
}

func TestTick_RescanFindsUnderReplicated(t *testing.T) {
	h := newHarness(t)
	h.apply(fsm.CmdRegisterNode, fsm.CommandRegisterNode{NodeID: "e", Address: "e:4000", FreeSpace: 500, CreatedAt: t0})
	h.completeChunk("c1", "a", "b", "c")

	h.rs.Tick() // first rescan: nothing to do
	require.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))

	// Two holders die without anyone calling TriggerRepair.
	h.killNode("b")
	h.killNode("c")

	h.clock.Set(t0.Add(time.Second))
	h.rs.Tick()
	require.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob), "rescan is not due yet")

	h.clock.Set(t0.Add(60 * time.Second))
	h.rs.Tick()
	assert.Len(t, h.prop.ofType(fsm.CmdCreateRepairJob), 2)
	assert.Len(t, h.activeTargets("c1"), 2)
}

func TestTick_NoopWhenNotLeader(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.createJob("j1", "c1", "a", "b")
	h.rs.DispatchForNode("a")
	h.prop.reset()
	h.prop.leader = false

	h.clock.Set(t0.Add(time.Hour))
	h.rs.Tick()

	assert.Zero(t, h.prop.count())
}

func TestDispatch_NoopWhenNotLeader(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.createJob("j1", "c1", "a", "b")
	h.prop.leader = false

	assert.Empty(t, h.rs.DispatchForNode("a"))
	assert.Zero(t, h.prop.count())
	assert.Equal(t, fsm.RepairStatusPending, h.job("j1").Status)
}

func TestTick_PrunesOldDoneJobs(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c")
	h.createJob("old", "c1", "a", "d")
	h.setJob("old", fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusDone, UpdatedAt: t0.Add(-time.Hour - time.Second)})
	h.createJob("recent", "c1", "a", "d")
	h.setJob("recent", fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusDone, UpdatedAt: t0.Add(-time.Minute)})

	h.rs.Tick()

	prunes := h.prop.ofType(fsm.CmdPruneRepairJobs)
	require.Len(t, prunes, 1)
	assert.Equal(t, t0.Add(-time.Hour), decode[fsm.CommandPruneRepairJobs](t, prunes[0]).Before)
	_, err := h.fsm.GetRepairJob("old")
	assert.ErrorIs(t, err, fsm.ErrJobNotFound)
	assert.Equal(t, fsm.RepairStatusDone, h.job("recent").Status)
}

func TestTick_NoPruneProposalWhenNothingToPrune(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c")

	h.rs.Tick()

	assert.Empty(t, h.prop.ofType(fsm.CmdPruneRepairJobs))
}

// ---------------------------------------------------------------------------
// Job completion
// ---------------------------------------------------------------------------

func TestOnJobComplete_SuccessAddsReplica(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")
	h.prop.reset()

	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", true, "")))

	updates := h.prop.ofType(fsm.CmdUpdateRepairJob)
	require.Len(t, updates, 1)
	assert.Equal(t, fsm.RepairStatusDone, decode[fsm.CommandUpdateRepairJob](t, updates[0]).Status)
	adds := h.prop.ofType(fsm.CmdAddChunkReplica)
	require.Len(t, adds, 1)
	assert.Equal(t, fsm.CommandAddChunkReplica{ChunkID: "c1", NodeID: "c"}, decode[fsm.CommandAddChunkReplica](t, adds[0]))

	ck, err := h.fsm.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, ck.Replicas)
}

func TestOnJobComplete_FailureSchedulesBackoff(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")

	now := t0.Add(10 * time.Second)
	h.clock.Set(now)
	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", false, "disk full")))

	job := h.job("j1")
	assert.Equal(t, fsm.RepairStatusFailed, job.Status)
	assert.Equal(t, uint64(1), job.Attempts)
	assert.Equal(t, now.Add(2*time.Second), job.NextAttemptAt)
	assert.Equal(t, "disk full", job.Error)
}

func TestOnJobComplete_StaleReportsAreIgnored(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")
	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", true, "")))
	h.prop.reset()

	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", true, "")), "duplicate success")
	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", false, "late failure")))

	assert.Zero(t, h.prop.count())
	assert.Equal(t, fsm.RepairStatusDone, h.job("j1").Status)
}

func TestOnJobComplete_UnknownJob(t *testing.T) {
	h := newHarness(t)
	assert.ErrorIs(t, h.rs.OnJobComplete(RepairReport{JobID: "ghost", Success: true}), fsm.ErrJobNotFound)
}

// redispatchAfterTimeout dispatches j1 from a, lets it time out, retries it
// and dispatches it again. It returns the report of the first dispatch.
func (h *harness) redispatchAfterTimeout() RepairReport {
	h.t.Helper()
	// Run the initial rescan now and no other, so that only j1's retry
	// covers the chunk's deficit.
	h.rs.cfg.RescanInterval = time.Hour
	h.rs.Tick()
	first := h.rs.DispatchForNode("a")
	require.Len(h.t, first, 1)
	h.clock.Set(t0.Add(2*time.Minute + time.Second))
	h.rs.Tick() // times out
	require.Equal(h.t, fsm.RepairStatusFailed, h.job("j1").Status)
	h.clock.Set(t0.Add(3 * time.Minute))
	h.rs.Tick() // retries: back to pending
	require.Equal(h.t, fsm.RepairStatusPending, h.job("j1").Status)
	require.Len(h.t, h.rs.DispatchForNode("a"), 1)
	return reportFor(first[0], true, "")
}

func TestOnJobComplete_LateSuccessForEarlierTargetIsIgnored(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	late := h.redispatchAfterTimeout()
	require.Equal(t, "d", h.job("j1").TargetNodeID, "the retry picked a new target")
	h.prop.reset()

	// The copy from the first dispatch landed on c, not on the job's
	// current target d.
	require.NoError(t, h.rs.OnJobComplete(late))

	assert.Empty(t, h.prop.ofType(fsm.CmdAddChunkReplica), "no phantom replica on d")
	assert.Equal(t, []string{"a", "b"}, h.replicas("c1"))
	assert.Equal(t, fsm.RepairStatusInProgress, h.job("j1").Status, "the current dispatch stays open")
}

func TestOnJobComplete_LateReportForEarlierDispatchIsIgnored(t *testing.T) {
	h := newHarness(t)
	h.killNode("d") // leaves c the only eligible target, so the retry keeps it
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	late := h.redispatchAfterTimeout()
	require.Equal(t, "c", h.job("j1").TargetNodeID)
	h.prop.reset()

	late.Success, late.Error = false, "late failure"
	require.NoError(t, h.rs.OnJobComplete(late))
	assert.Zero(t, h.prop.count(), "a late failure does not fail the new dispatch")
	assert.Equal(t, fsm.RepairStatusInProgress, h.job("j1").Status)

	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", true, "")))
	assert.Equal(t, fsm.RepairStatusDone, h.job("j1").Status, "the current dispatch is credited")
	assert.Equal(t, []string{"a", "b", "c"}, h.replicas("c1"))
}

func TestOnJobComplete_SuccessAfterTimeoutIsCredited(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")
	h.clock.Set(t0.Add(2*time.Minute + time.Second))
	h.rs.Tick() // times out, but keeps its target until retried
	require.Equal(t, fsm.RepairStatusFailed, h.job("j1").Status)

	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", true, "")))

	assert.Equal(t, fsm.RepairStatusDone, h.job("j1").Status)
	assert.Equal(t, []string{"a", "b", "c"}, h.replicas("c1"))
}

func TestOnJobComplete_ReplicaRegisteredEvenIfClosingFails(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")
	h.prop.failOnce(fsm.CmdUpdateRepairJob)

	require.Error(t, h.rs.OnJobComplete(h.reportOf("j1", true, "")))

	ck, err := h.fsm.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, ck.Replicas, "the replica is registered first")
	assert.Equal(t, fsm.RepairStatusInProgress, h.job("j1").Status)

	// The unclosed job times out and its retry finds nothing left to do.
	h.clock.Set(t0.Add(2*time.Minute + time.Second))
	h.rs.Tick()
	h.clock.Set(t0.Add(3 * time.Minute))
	h.rs.Tick()

	assert.Equal(t, fsm.RepairStatusDone, h.job("j1").Status)
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob), "no extra copy is scheduled")
}

// ---------------------------------------------------------------------------
// Reclaiming stalled jobs
// ---------------------------------------------------------------------------

func TestTick_ReclaimsPendingJobWithDeadSource(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.killNode("a") // the source dies before it ever heartbeats the job

	h.rs.Tick()

	job := h.job("j1")
	assert.Equal(t, fsm.RepairStatusFailed, job.Status)
	assert.Equal(t, uint64(1), job.Attempts)

	// After the backoff the chunk converges to RF from the surviving source.
	h.clock.Set(t0.Add(3 * time.Second))
	h.rs.Tick()

	active := h.fsm.ActiveRepairJobs("c1")
	require.Len(t, active, 2, "RF=3 with one live replica needs two copies")
	for _, j := range active {
		assert.Equal(t, "b", j.SourceNodeID)
	}
	assert.NotEqual(t, fsm.RepairStatusPending, h.job("j1").Status, "the stale job must not linger as active")
}

func TestTick_ReclaimsUndispatchedPendingAfterTimeout(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c") // a is alive but never heartbeats

	h.clock.Set(t0.Add(time.Minute))
	h.rs.Tick()
	require.Equal(t, fsm.RepairStatusPending, h.job("j1").Status)

	now := t0.Add(2*time.Minute + time.Second)
	h.clock.Set(now)
	h.rs.Tick()

	job := h.job("j1")
	assert.Equal(t, fsm.RepairStatusFailed, job.Status)
	assert.Zero(t, job.Attempts, "queue delay is not a failed attempt")
	assert.Equal(t, now.Add(time.Second), job.NextAttemptAt)
}

// ---------------------------------------------------------------------------
// Repair requests and concurrency
// ---------------------------------------------------------------------------

func TestRequestRepair_DoesNotWaitForPlanning(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c")
	h.rs.Tick() // the initial rescan finds nothing; the next is not due for 60s
	h.apply(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{ChunkID: "c1", NodeID: "c", EvictedAt: t0})

	h.rs.planMu.Lock() // simulate a long tick in progress
	done := make(chan struct{})
	go func() {
		h.rs.RequestRepair("c1")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RequestRepair waited for planMu")
	}
	h.rs.planMu.Unlock()
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))

	h.clock.Set(t0.Add(time.Second))
	h.rs.Tick()

	assert.Len(t, h.prop.ofType(fsm.CmdCreateRepairJob), 1)
	assert.Len(t, h.activeTargets("c1"), 1)
}

func TestRequestRepair_WakesTickLoop(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	cfg := testConfig(h.clock)
	cfg.TickInterval = time.Hour // only the wake-up can plan the request
	rs := NewRepairScheduler(h.prop, h.fsm, placement.LeastLoadedStrategy{}, placement.MostFreeSpaceStrategy{}, cfg)
	rs.Start(context.Background())
	defer rs.Stop()

	rs.RequestRepair("c1")

	assert.Eventually(t, func() bool {
		return len(h.prop.ofType(fsm.CmdCreateRepairJob)) == 1
	}, 2*time.Second, time.Millisecond)
}

func TestConcurrentPlanningAndDispatch(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")

	var mu sync.Mutex
	dispatched := map[string]int{}
	dispatch := func() {
		for range 50 {
			for _, j := range h.rs.DispatchForNode("a") {
				mu.Lock()
				dispatched[j.JobID]++
				mu.Unlock()
			}
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 20 {
			h.plan("c1")
		}
	})
	wg.Go(func() {
		for range 20 {
			h.rs.Tick()
		}
	})
	wg.Go(dispatch)
	wg.Go(dispatch)
	wg.Wait()
	for _, j := range h.rs.DispatchForNode("a") { // whatever was created last
		dispatched[j.JobID]++
	}

	assert.Len(t, h.prop.ofType(fsm.CmdCreateRepairJob), 2, "RF=3 with one live replica needs exactly two jobs")
	assert.Len(t, dispatched, 2)
	for id, n := range dispatched {
		assert.Equal(t, 1, n, "job %s dispatched more than once", id)
	}
}

// ---------------------------------------------------------------------------
// Draining
// ---------------------------------------------------------------------------

func TestDrain_OnlyReplicaIsSource(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "d")
	h.drainNode("d")

	h.rs.TriggerRepair("d")

	created := h.prop.ofType(fsm.CmdCreateRepairJob)
	require.Len(t, created, 3, "a draining replica does not count toward RF")
	for _, c := range created {
		assert.Equal(t, "d", decode[fsm.CommandCreateRepairJob](t, c).SourceNode)
	}
	assert.ElementsMatch(t, []string{"a", "b", "c"}, h.activeTargets("c1"))
	assert.Empty(t, h.prop.ofType(fsm.CmdEvictChunkFromNode))
	assert.Equal(t, []string{"d"}, h.replicas("c1"))
}

func TestDrain_EvictAfterRF(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "d")
	h.drainNode("d")
	h.rs.TriggerRepair("d")
	jobs := h.rs.DispatchForNode("d")
	require.Len(t, jobs, 3)

	for i, job := range jobs {
		require.NoError(t, h.rs.OnJobComplete(h.reportOf(job.JobID, true, "")))
		if i < len(jobs)-1 {
			assert.Empty(t, h.prop.ofType(fsm.CmdEvictChunkFromNode), "d stays listed until RF is met without it")
		}
	}

	evicts := h.prop.ofType(fsm.CmdEvictChunkFromNode)
	require.Len(t, evicts, 1)
	ev := decode[fsm.CommandEvictChunkFromNode](t, evicts[0])
	assert.Equal(t, "c1", ev.ChunkID)
	assert.Equal(t, "d", ev.NodeID)
	assert.ElementsMatch(t, []string{"a", "b", "c"}, h.replicas("c1"))
}

func TestDrain_EvictsAtOnceWhenAlreadyAtRF(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c", "d")
	h.drainNode("d")

	h.rs.TriggerRepair("d")

	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))
	require.Len(t, h.prop.ofType(fsm.CmdEvictChunkFromNode), 1)
	assert.Equal(t, []string{"a", "b", "c"}, h.replicas("c1"))
}

func TestDrain_EvictNeverDropsBelowRF(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "c", "d")
	h.drainNode("d")
	// c dies between the scheduler's read and its evict proposal.
	h.prop.beforeApply = func(cmd fsm.MetadataCommand) {
		if cmd.Type == fsm.CmdEvictChunkFromNode {
			h.prop.beforeApply = nil
			h.killNode("c")
		}
	}

	h.rs.TriggerRepair("d")

	evicts := h.prop.ofType(fsm.CmdEvictChunkFromNode)
	require.Len(t, evicts, 1)
	assert.Equal(t, 3, decode[fsm.CommandEvictChunkFromNode](t, evicts[0]).RequireDurableAtLeast)
	assert.Equal(t, []string{"a", "b", "c", "d"}, h.replicas("c1"), "d is kept: without it only a and b remain")
}

func TestDrain_PrefersStayingSource(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "d")
	// a is busier, so the source strategy alone would pick d.
	h.apply(fsm.CmdUpdateNodeSpace, fsm.CommandUpdateNodeSpace{NodeID: "a", FreeSpace: 1000, ChunkCount: 10, UpdatedAt: t0})
	h.drainNode("d")

	h.rs.TriggerRepair("d")

	active := h.fsm.ActiveRepairJobs("c1")
	require.Len(t, active, 2)
	for _, j := range active {
		assert.Equal(t, "a", j.SourceNodeID, "copy from a node that stays, not the leaving one")
	}
}

func TestTick_KeepsInFlightJobFromDrainingSource(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "d")
	h.createJob("j1", "c1", "d", "b")
	h.rs.DispatchForNode("d")
	h.drainNode("d")

	h.rs.Tick()

	assert.Equal(t, fsm.RepairStatusInProgress, h.job("j1").Status, "a draining source is still valid")
}

func TestDrain_DepartedSoleSourceEventuallyLost(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "d")
	h.drainNode("d")
	h.rs.TriggerRepair("d")
	var jobIDs []string
	for _, c := range h.prop.ofType(fsm.CmdCreateRepairJob) {
		jobIDs = append(jobIDs, decode[fsm.CommandCreateRepairJob](t, c).JobID)
	}
	require.Len(t, jobIDs, 3)

	// d departs without dispatching its jobs; the watcher marks it dead.
	h.killNode("d")
	h.rs.TriggerRepair("d")
	require.Empty(t, h.replicas("c1"), "a dead node is evicted at once")

	settled := func() bool {
		for _, id := range jobIDs {
			if h.job(id).Status != fsm.RepairStatusLost {
				return false
			}
		}
		return true
	}
	now := t0
	for range h.rs.cfg.MaxAttempts {
		if settled() {
			break
		}
		now = now.Add(h.rs.cfg.JobTimeout + time.Hour) // past any timeout and backoff
		h.clock.Set(now)
		h.rs.Tick()
	}

	ck, err := h.fsm.GetChunk("c1")
	require.NoError(t, err)
	assert.Equal(t, fsm.ChunkStatusLost, ck.Status)
	for _, id := range jobIDs {
		job := h.job(id)
		assert.Equal(t, fsm.RepairStatusLost, job.Status)
		assert.Equal(t, uint64(1), job.Attempts, "losing the source costs an attempt")
	}
}

func TestRequestNodeRepair_DoesNotWaitForPlanning(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b", "d")
	h.rs.Tick() // the initial rescan finds nothing; the next is not due for 60s
	h.drainNode("d")

	h.rs.planMu.Lock() // simulate a long tick in progress
	done := make(chan struct{})
	go func() {
		h.rs.RequestNodeRepair("d")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("RequestNodeRepair waited for planMu")
	}
	h.rs.planMu.Unlock()
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))

	h.clock.Set(t0.Add(time.Second))
	h.rs.Tick()

	assert.Equal(t, []string{"c"}, h.activeTargets("c1"))
	assert.Empty(t, h.prop.ofType(fsm.CmdEvictChunkFromNode))
}

// ---------------------------------------------------------------------------
// Lifecycle and helpers
// ---------------------------------------------------------------------------

func TestStartStop_TicksUntilStopped(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	cfg := testConfig(h.clock)
	cfg.TickInterval = time.Millisecond
	rs := NewRepairScheduler(h.prop, h.fsm, placement.LeastLoadedStrategy{}, placement.MostFreeSpaceStrategy{}, cfg)

	rs.Start(context.Background())
	require.Eventually(t, func() bool {
		return len(h.prop.ofType(fsm.CmdCreateRepairJob)) == 2
	}, 2*time.Second, time.Millisecond, "the tick loop rescans and repairs the chunk")
	rs.Stop()

	n := h.prop.count()
	time.Sleep(10 * time.Millisecond)
	assert.Equal(t, n, h.prop.count(), "no proposals after Stop")
	rs.Stop() // idempotent
}

func TestRetryDelay(t *testing.T) {
	cases := map[uint64]time.Duration{
		0: time.Second, 1: 2 * time.Second, 2: 4 * time.Second, 5: 32 * time.Second,
		6: 60 * time.Second, 8: 60 * time.Second, 64: 60 * time.Second,
	}
	for attempts, want := range cases {
		assert.Equal(t, want, retryDelay(attempts), "attempts=%d", attempts)
	}
}

// ---------------------------------------------------------------------------
// Deleted files
// ---------------------------------------------------------------------------

func (h *harness) deleteFileOf(chunkID string) {
	h.t.Helper()
	h.apply(fsm.CmdDeleteFile, fsm.CommandDeleteFile{FileID: "file-" + chunkID, UpdatedAt: t0})
}

func TestRescan_IgnoresDeletingChunks(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a") // under-replicated
	h.completeChunk("c2", "b") // its only holder dies
	h.killNode("b")
	h.deleteFileOf("c1")
	h.deleteFileOf("c2")

	h.rs.Tick()
	h.plan("c1")

	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob), "a deleting chunk is not repaired")
	assert.Empty(t, h.prop.ofType(fsm.CmdMarkChunkLost), "a deleting chunk is never lost")
}

func TestTriggerRepair_PurgesDeletingChunksOfDeadNode(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.deleteFileOf("c1")
	h.apply(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{ChunkID: "c1", NodeID: "a", EvictedAt: t0})
	h.killNode("b") // the last holder dies before deleting its copy

	h.rs.TriggerRepair("b")

	_, err := h.fsm.GetChunk("c1")
	assert.ErrorIs(t, err, fsm.ErrChunkNotFound)
	_, err = h.fsm.GetFile("file-c1")
	assert.ErrorIs(t, err, fsm.ErrFileNotFound)
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))
}

func TestTick_ClosesActiveJobsOfDeletingChunk(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.createJob("pending", "c1", "a", "b")
	h.createJob("running", "c1", "a", "c")
	h.setJob("running", fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusInProgress, DispatchedAt: t0, UpdatedAt: t0})
	h.deleteFileOf("c1")

	assert.Empty(t, h.rs.DispatchForNode("a"), "a deleting chunk is not copied")

	h.rs.Tick()

	assert.Equal(t, fsm.RepairStatusDone, h.job("pending").Status)
	assert.Equal(t, fsm.RepairStatusDone, h.job("running").Status)
	assert.Empty(t, h.fsm.ActiveRepairJobs("c1"))
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))
}

func TestOnJobComplete_SuccessOnPurgedChunkClosesJob(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.createJob("j1", "c1", "a", "b")
	h.setJob("j1", fsm.CommandUpdateRepairJob{Status: fsm.RepairStatusInProgress, DispatchedAt: t0, UpdatedAt: t0})
	h.deleteFileOf("c1")
	h.apply(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{ChunkID: "c1", NodeID: "a", EvictedAt: t0})
	_, err := h.fsm.GetChunk("c1")
	require.ErrorIs(t, err, fsm.ErrChunkNotFound, "precondition: the chunk is purged")

	require.NoError(t, h.rs.OnJobComplete(h.reportOf("j1", true, "")))
	assert.Equal(t, fsm.RepairStatusDone, h.job("j1").Status)
}

func TestTick_ClosesFailedJobOfDeletedChunk(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a")
	h.createJob("j1", "c1", "a", "b")
	h.failJobTimes("j1", 1)
	h.deleteFileOf("c1")

	h.clock.Set(t0.Add(time.Minute))
	h.rs.Tick()

	assert.Equal(t, fsm.RepairStatusDone, h.job("j1").Status, "no deficit: the chunk is being deleted")
	assert.Empty(t, h.prop.ofType(fsm.CmdCreateRepairJob))
}

// NodeRegistered runs in the RegisterNode RPC handler, so it must not wait
// behind a running tick: its transitions are conditional and need no lock.
func TestNodeRegistered_DoesNotWaitForPlanning(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.createJob("j1", "c1", "a", "c")
	h.rs.DispatchForNode("a")

	h.rs.planMu.Lock() // simulate a long tick in progress
	done := make(chan struct{})
	go func() {
		h.rs.NodeRegistered("a")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("NodeRegistered waited for planMu")
	}
	h.rs.planMu.Unlock()
	assert.Equal(t, fsm.RepairStatusFailed, h.job("j1").Status, "requeued")
}

func TestNodeRegistered_RequeuesItsDispatchedJobs(t *testing.T) {
	h := newHarness(t)
	h.completeChunk("c1", "a", "b")
	h.completeChunk("c2", "a", "b")
	h.createJob("j1", "c1", "a", "c") // dispatched to a, which restarts
	h.createJob("j2", "c2", "b", "c") // dispatched to b, which does not
	h.rs.DispatchForNode("a")
	h.rs.DispatchForNode("b")

	h.clock.Set(t0.Add(10 * time.Second)) // far within the job timeout
	h.rs.NodeRegistered("a")

	j1 := h.job("j1")
	assert.Equal(t, fsm.RepairStatusFailed, j1.Status, "a's dispatched job was lost with its process")
	assert.Zero(t, j1.Attempts, "a restart is not the job's failure")
	assert.Equal(t, fsm.RepairStatusInProgress, h.job("j2").Status, "another source's job is untouched")

	// The retry path re-plans it right away.
	h.clock.Set(t0.Add(12 * time.Second))
	h.rs.Tick()
	assert.Equal(t, fsm.RepairStatusPending, h.job("j1").Status)

	// A success a's old process still managed to report is accepted.
	h2 := newHarness(t)
	h2.completeChunk("c1", "a", "b")
	h2.createJob("j1", "c1", "a", "c")
	dispatched := h2.rs.DispatchForNode("a")
	require.Len(t, dispatched, 1)
	h2.rs.NodeRegistered("a")
	require.NoError(t, h2.rs.OnJobComplete(reportFor(dispatched[0], true, "")))
	assert.Equal(t, fsm.RepairStatusDone, h2.job("j1").Status)
	assert.Contains(t, h2.replicas("c1"), "c")
}
