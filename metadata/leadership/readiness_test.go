package leadership

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
)

// fakeRaft is a Raft whose state, term and barrier outcome tests control.
type fakeRaft struct {
	mu        sync.Mutex
	state     raft.RaftState
	term      uint64
	barriers  []error // outcomes of the next barriers; nil once exhausted
	onBarrier func(f *fakeRaft)
	calls     int
}

func (f *fakeRaft) State() raft.RaftState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state
}

func (f *fakeRaft) CurrentTerm() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.term
}

func (f *fakeRaft) set(state raft.RaftState, term uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state, f.term = state, term
}

func (f *fakeRaft) Barrier(time.Duration) raft.Future {
	f.mu.Lock()
	f.calls++
	var err error
	if len(f.barriers) > 0 {
		err, f.barriers = f.barriers[0], f.barriers[1:]
	}
	hook := f.onBarrier
	f.mu.Unlock()
	if hook != nil {
		hook(f)
	}
	return future{err}
}

type future struct{ err error }

func (f future) Error() error { return f.err }

func TestReadiness_NotLeaderUntilCaughtUp(t *testing.T) {
	r := &fakeRaft{state: raft.Leader, term: 3}
	ready := NewReadiness(r, time.Second)

	assert.False(t, ready.IsLeader(), "a new leader has not applied earlier terms yet")
	assert.True(t, ready.CatchUp(context.Background()))
	assert.True(t, ready.IsLeader())
}

func TestReadiness_NewTermNeedsNewCatchUp(t *testing.T) {
	r := &fakeRaft{state: raft.Leader, term: 3}
	ready := NewReadiness(r, time.Second)
	ready.CatchUp(context.Background())

	r.set(raft.Follower, 4)
	assert.False(t, ready.IsLeader())
	r.set(raft.Leader, 5)
	assert.False(t, ready.IsLeader(), "caught up in term 3, not 5")
	assert.True(t, ready.CatchUp(context.Background()))
	assert.True(t, ready.IsLeader())

	ready.Reset()
	assert.False(t, ready.IsLeader())
}

func TestReadiness_RetriesFailedBarrier(t *testing.T) {
	r := &fakeRaft{state: raft.Leader, term: 1, barriers: []error{raft.ErrEnqueueTimeout, raft.ErrEnqueueTimeout}}
	ready := NewReadiness(r, time.Second)

	assert.True(t, ready.CatchUp(context.Background()))
	assert.Equal(t, 3, r.calls)
	assert.True(t, ready.IsLeader())
}

func TestReadiness_GivesUpWhenLeadershipLost(t *testing.T) {
	r := &fakeRaft{state: raft.Leader, term: 1, barriers: []error{raft.ErrLeadershipLost}}
	r.onBarrier = func(f *fakeRaft) { f.set(raft.Follower, 1) }
	ready := NewReadiness(r, time.Second)

	assert.False(t, ready.CatchUp(context.Background()))
	assert.False(t, ready.IsLeader())
}

func TestReadiness_TermChangeDuringBarrierIsNotReady(t *testing.T) {
	r := &fakeRaft{state: raft.Leader, term: 1}
	r.onBarrier = func(f *fakeRaft) { f.set(raft.Leader, 2) } // lost and regained meanwhile
	ready := NewReadiness(r, time.Second)

	assert.False(t, ready.CatchUp(context.Background()))
	assert.False(t, ready.IsLeader())
}

func TestReadiness_CatchUpStopsWithContext(t *testing.T) {
	r := &fakeRaft{state: raft.Leader, term: 1}
	r.barriers = []error{errors.New("failing")}
	ready := NewReadiness(r, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assert.False(t, ready.CatchUp(ctx))
	assert.False(t, ready.IsLeader())
}

func TestReadiness_FollowerNeverReady(t *testing.T) {
	r := &fakeRaft{state: raft.Follower, term: 1}
	ready := NewReadiness(r, time.Second)

	assert.False(t, ready.CatchUp(context.Background()))
	assert.Zero(t, r.calls, "no barrier off the leader")
	assert.False(t, ready.IsLeader())
}
