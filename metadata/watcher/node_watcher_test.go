package watcher

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockProposer records all proposed commands and allows controlling
// leadership status.
type mockProposer struct {
	mu       sync.Mutex
	leader   bool
	proposed []fsm.MetadataCommand
	err      error // if non-nil, Propose returns this
}

func (m *mockProposer) IsLeader() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.leader
}

func (m *mockProposer) setLeader(v bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leader = v
}

func (m *mockProposer) Propose(cmd fsm.MetadataCommand) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.proposed = append(m.proposed, cmd)
	return nil
}

func (m *mockProposer) getProposed() []fsm.MetadataCommand {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]fsm.MetadataCommand, len(m.proposed))
	copy(cp, m.proposed)
	return cp
}

// mockRepairTriggerer records TriggerRepair calls.
type mockRepairTriggerer struct {
	mu        sync.Mutex
	triggered []string
}

func (m *mockRepairTriggerer) TriggerRepair(deadNodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.triggered = append(m.triggered, deadNodeID)
}

func (m *mockRepairTriggerer) getTriggered() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]string, len(m.triggered))
	copy(cp, m.triggered)
	return cp
}

// fakeClock is a manually advanced clock for deterministic sweeps.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// helpers

func newTestFSM(t *testing.T) *fsm.MetadataFSM {
	t.Helper()
	return fsm.NewEmptyMetadataFsm(logging.NewCLogger())
}

func applyCmd(t *testing.T, m *fsm.MetadataFSM, typ fsm.MetadataCmdType, payload any) {
	t.Helper()
	p, err := json.Marshal(payload)
	require.NoError(t, err)
	data, err := json.Marshal(fsm.MetadataCommand{Type: typ, Payload: p})
	require.NoError(t, err)
	require.Nil(t, m.Apply(&raft.Log{Index: 1, Term: 1, Data: data}))
}

func seedAliveNode(t *testing.T, m *fsm.MetadataFSM, nodeID string, at time.Time) {
	t.Helper()
	applyCmd(t, m, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID:    nodeID,
		Address:   nodeID + ":8000",
		FreeSpace: 1000,
		CreatedAt: at,
	})
}

func seedDeadNode(t *testing.T, m *fsm.MetadataFSM, nodeID string, at time.Time) {
	t.Helper()
	seedAliveNode(t, m, nodeID, at)
	applyCmd(t, m, fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: nodeID, UpdatedAt: at})
}

type harness struct {
	fsm      *fsm.MetadataFSM
	clock    *fakeClock
	proposer *mockProposer
	repair   *mockRepairTriggerer
	nw       *NodeWatcher
}

func newHarness(t *testing.T, leader bool) *harness {
	t.Helper()
	h := &harness{
		fsm:      newTestFSM(t),
		clock:    newFakeClock(),
		proposer: &mockProposer{leader: leader},
		repair:   &mockRepairTriggerer{},
	}
	h.nw = NewNodeWatcher(h.fsm, h.proposer, h.repair, WatcherConfig{
		SuspectTimeout: 10 * time.Second,
		DeadTimeout:    30 * time.Second,
		Interval:       5 * time.Second,
		Now:            h.clock.Now,
	})
	return h
}

// proposedFor returns the node IDs of all proposed commands of type typ.
func proposedFor(t *testing.T, cmds []fsm.MetadataCommand, typ fsm.MetadataCmdType) []string {
	t.Helper()
	var ids []string
	for _, c := range cmds {
		if c.Type != typ {
			continue
		}
		var p struct {
			NodeID string `json:"node_id"`
		}
		require.NoError(t, json.Unmarshal(c.Payload, &p))
		ids = append(ids, p.NodeID)
	}
	return ids
}

// Tests

func TestSweep_SkipsWhenNotLeader(t *testing.T) {
	h := newHarness(t, false)
	seedAliveNode(t, h.fsm, "node-1", h.clock.Now())
	h.nw.OnLeadershipGained()
	h.clock.Advance(time.Minute)
	h.nw.Sweep()

	assert.Empty(t, h.proposer.getProposed())
	assert.Empty(t, h.repair.getTriggered())
}

func TestSweep_NoDeathDuringLeadershipGrace(t *testing.T) {
	h := newHarness(t, true)
	for _, id := range []string{"a", "b", "c"} {
		seedAliveNode(t, h.fsm, id, h.clock.Now())
	}
	h.nw.OnLeadershipGained() // t0; nodes never observed

	h.clock.Advance(25 * time.Second) // > Suspect(10s), < Dead(30s)
	h.nw.Sweep()

	proposed := h.proposer.getProposed()
	assert.ElementsMatch(t, []string{"a", "b", "c"}, proposedFor(t, proposed, fsm.CmdMarkNodeSuspect))
	assert.Empty(t, proposedFor(t, proposed, fsm.CmdMarkNodeDead), "no node may die inside the grace period")
	assert.Empty(t, h.repair.getTriggered())
}

// A sweep tick can land after this node regains leadership but before the
// async LeaderCh consumer calls OnLeadershipGained. Sweep must detect the
// false->true transition itself and reset the grace period.
func TestSweep_ResetsGraceOnLeadershipTransition(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "a", h.clock.Now())
	h.nw.OnLeadershipGained()
	h.nw.Observe("a") // t0, while leader
	h.nw.Sweep()
	require.Empty(t, h.proposer.getProposed())

	h.proposer.setLeader(false)
	h.nw.Sweep() // sees follower state

	h.clock.Advance(40 * time.Second)
	h.proposer.setLeader(true)
	// OnLeadershipGained deliberately NOT called: LeaderCh consumer is late.
	h.nw.Sweep()

	assert.Empty(t, h.proposer.getProposed(), "stale lastSeen must not be used after regaining leadership")
	assert.Empty(t, h.repair.getTriggered())
}

func TestSweep_ObservedNodeStaysAlive(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "a", h.clock.Now())
	h.nw.OnLeadershipGained()

	h.clock.Advance(29 * time.Second)
	h.nw.Observe("a")
	h.clock.Advance(2 * time.Second) // t0+31s, last seen 2s ago
	h.nw.Sweep()

	assert.Empty(t, h.proposer.getProposed())
	assert.Empty(t, h.repair.getTriggered())
}

func TestSweep_SuspectThenDead(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "a", h.clock.Now())
	h.nw.OnLeadershipGained()

	h.clock.Advance(11 * time.Second)
	h.nw.Sweep()
	proposed := h.proposer.getProposed()
	require.Len(t, proposed, 1)
	assert.Equal(t, fsm.CmdMarkNodeSuspect, proposed[0].Type)
	assert.Empty(t, h.repair.getTriggered())

	// The mock proposer does not apply commands; mirror the commit.
	applyCmd(t, h.fsm, fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{NodeID: "a", UpdatedAt: h.clock.Now()})

	// Still suspect and within the dead timeout: nothing new is proposed.
	h.clock.Advance(10 * time.Second) // t0+21s
	h.nw.Sweep()
	assert.Len(t, h.proposer.getProposed(), 1)

	h.clock.Advance(10 * time.Second) // t0+31s
	h.nw.Sweep()
	proposed = h.proposer.getProposed()
	require.Len(t, proposed, 2)
	assert.Equal(t, fsm.CmdMarkNodeDead, proposed[1].Type)
	assert.Equal(t, []string{"a"}, h.repair.getTriggered())
}

func TestSweep_AliveStraightToDeadWhenVeryStale(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "a", h.clock.Now())
	h.nw.OnLeadershipGained()
	h.clock.Advance(time.Minute)
	h.nw.Sweep()

	proposed := h.proposer.getProposed()
	require.Len(t, proposed, 1)
	assert.Equal(t, fsm.CmdMarkNodeDead, proposed[0].Type)
	assert.Equal(t, []string{"a"}, h.repair.getTriggered())
}

func TestSweep_IgnoresDeadNodes(t *testing.T) {
	h := newHarness(t, true)
	seedDeadNode(t, h.fsm, "dead", h.clock.Now())

	h.nw.OnLeadershipGained()
	h.clock.Advance(time.Minute)
	h.nw.Sweep()

	assert.Empty(t, h.proposer.getProposed())
	assert.Empty(t, h.repair.getTriggered())
}

func TestSweep_DrainingNodeBecomesDeadAfterDeadTimeout(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "drain", h.clock.Now())
	applyCmd(t, h.fsm, fsm.CmdDeregisterNode, fsm.CommandDeregisterNode{NodeID: "drain", UpdatedAt: h.clock.Now()})
	h.nw.OnLeadershipGained()

	// Past the suspect timeout: a draining node is never made suspect.
	h.clock.Advance(25 * time.Second)
	h.nw.Sweep()
	assert.Empty(t, h.proposer.getProposed())
	assert.Empty(t, h.repair.getTriggered())

	h.clock.Advance(10 * time.Second) // t0+35s
	h.nw.Sweep()
	proposed := h.proposer.getProposed()
	assert.Equal(t, []string{"drain"}, proposedFor(t, proposed, fsm.CmdMarkNodeDead))
	assert.Empty(t, proposedFor(t, proposed, fsm.CmdMarkNodeSuspect))
	assert.Equal(t, []string{"drain"}, h.repair.getTriggered())
}

func TestSweep_HeartbeatingDrainingNodeStaysDraining(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "drain", h.clock.Now())
	applyCmd(t, h.fsm, fsm.CmdDeregisterNode, fsm.CommandDeregisterNode{NodeID: "drain", UpdatedAt: h.clock.Now()})
	h.nw.OnLeadershipGained()

	h.clock.Advance(29 * time.Second)
	h.nw.Observe("drain")
	h.clock.Advance(29 * time.Second)
	h.nw.Sweep()

	assert.Empty(t, h.proposer.getProposed())
	assert.Empty(t, h.repair.getTriggered())
}

func TestSweep_MultipleNodes(t *testing.T) {
	h := newHarness(t, true)
	for _, id := range []string{"a", "b", "c"} {
		seedAliveNode(t, h.fsm, id, h.clock.Now())
	}
	seedDeadNode(t, h.fsm, "d", h.clock.Now())
	h.nw.OnLeadershipGained()

	h.clock.Advance(20 * time.Second)
	h.nw.Observe("b")
	h.clock.Advance(15 * time.Second) // a, c are 35s stale; b is 15s stale
	h.nw.Sweep()

	proposed := h.proposer.getProposed()
	assert.ElementsMatch(t, []string{"a", "c"}, proposedFor(t, proposed, fsm.CmdMarkNodeDead))
	assert.ElementsMatch(t, []string{"b"}, proposedFor(t, proposed, fsm.CmdMarkNodeSuspect))
	assert.ElementsMatch(t, []string{"a", "c"}, h.repair.getTriggered())
}

func TestOnLeadershipGained_ClearsLastSeenAndResetsGrace(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "a", h.clock.Now())
	h.nw.Observe("a")
	ts, ok := h.nw.LastSeen("a")
	require.True(t, ok)
	assert.Equal(t, h.clock.Now(), ts)

	h.clock.Advance(time.Minute)
	h.nw.OnLeadershipGained()
	_, ok = h.nw.LastSeen("a")
	assert.False(t, ok)

	h.clock.Advance(5 * time.Second)
	h.nw.Sweep()
	assert.Empty(t, h.proposer.getProposed(), "fresh leadership must not condemn nodes")
}

func TestGetAllNodes(t *testing.T) {
	f := newTestFSM(t)
	now := time.Now()
	seedAliveNode(t, f, "node-1", now)
	seedAliveNode(t, f, "node-2", now)
	seedDeadNode(t, f, "node-3", now)

	assert.Len(t, f.GetAllNodes(), 3, "should return all nodes regardless of status")
}

func TestStartAndStop(t *testing.T) {
	f := newTestFSM(t)
	nw := NewNodeWatcher(f, &mockProposer{leader: false}, &mockRepairTriggerer{}, WatcherConfig{
		SuspectTimeout: 10 * time.Second,
		DeadTimeout:    30 * time.Second,
		Interval:       50 * time.Millisecond,
	})

	done := make(chan struct{})
	go func() {
		nw.Start()
		close(done)
	}()

	time.Sleep(150 * time.Millisecond)
	nw.Stop()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("NodeWatcher did not stop within timeout")
	}
}

func TestSweep_DeadProposalExpectsTheStatusSeen(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "a", h.clock.Now())
	applyCmd(t, h.fsm, fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{NodeID: "a", UpdatedAt: h.clock.Now()})
	h.nw.OnLeadershipGained()
	h.clock.Advance(time.Minute)

	h.nw.Sweep()

	proposed := h.proposer.getProposed()
	require.Len(t, proposed, 1)
	require.Equal(t, fsm.CmdMarkNodeDead, proposed[0].Type)
	var cmd fsm.CommandMarkNodeDead
	require.NoError(t, json.Unmarshal(proposed[0].Payload, &cmd))
	assert.Equal(t, fsm.NodeStatusSuspect, cmd.ExpectStatus,
		"a node revived since the sweep read it is left alone by the FSM")
}

func TestSweep_HeartbeatDuringSweepSparesNode(t *testing.T) {
	h := newHarness(t, true)
	seedAliveNode(t, h.fsm, "a", h.clock.Now())
	h.nw.OnLeadershipGained()
	h.clock.Advance(time.Minute)
	// "a" heartbeats after the sweep judged it silent but before the sweep
	// proposes: the sweep reads the clock once when it starts and again
	// just before proposing.
	calls := 0
	h.nw.cfg.Now = func() time.Time {
		calls++
		if calls == 2 {
			h.nw.Observe("a")
		}
		return h.clock.Now()
	}

	h.nw.Sweep()

	assert.Empty(t, h.proposer.getProposed(), "the node was heard from just before the proposal")
	assert.Empty(t, h.repair.getTriggered())
}
