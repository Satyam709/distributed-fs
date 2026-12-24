// Package leadership tells the leader-local components (node watcher,
// repair scheduler, garbage collector, block-report worker) when they may
// act.
//
// Raft reports a node as leader as soon as it wins an election, before its
// FSM has applied the entries committed under earlier terms. A component
// that read the FSM then would act on stale state: mark nodes dead that
// were revived, re-plan repairs that already finished, collect uploads that
// were committed. Readiness closes that window: it is ready only once a
// Raft barrier issued in the current term has been applied.
package leadership

import (
	"context"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// retryPause is the wait between failed barrier attempts.
const retryPause = 100 * time.Millisecond

// Raft is the subset of *raft.Raft that Readiness uses.
type Raft interface {
	State() raft.RaftState
	CurrentTerm() uint64
	Barrier(timeout time.Duration) raft.Future
}

// Readiness tracks whether this node is the Raft leader with an FSM that
// has caught up with its term. It is safe for concurrent use.
type Readiness struct {
	raft           Raft
	barrierTimeout time.Duration

	mu        sync.Mutex
	readyTerm uint64 // the term caught up in; 0 if none (terms start at 1)
}

// NewReadiness returns a Readiness for r. barrierTimeout bounds how long one
// barrier may wait to be enqueued.
func NewReadiness(r Raft, barrierTimeout time.Duration) *Readiness {
	return &Readiness{raft: r, barrierTimeout: barrierTimeout}
}

// IsLeader reports whether this node is the leader and has caught up in its
// current term (see CatchUp). Leader-local components act only while it
// holds.
func (r *Readiness) IsLeader() bool {
	if r.raft.State() != raft.Leader {
		return false
	}
	term := r.raft.CurrentTerm()
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.readyTerm == term
}

// CatchUp waits until the FSM has applied every entry committed before this
// node's current leadership term, by issuing a Raft barrier, and then marks
// the node ready for that term. A failed barrier is retried while the node
// stays leader in the same term. It reports whether the node became ready;
// it gives up when leadership is lost or ctx ends. Calling it again in the
// same term is harmless.
func (r *Readiness) CatchUp(ctx context.Context) bool {
	if r.raft.State() != raft.Leader {
		return false
	}
	term := r.raft.CurrentTerm()
	for {
		err := r.raft.Barrier(r.barrierTimeout).Error()
		if r.raft.State() != raft.Leader || r.raft.CurrentTerm() != term {
			return false
		}
		if err == nil {
			r.mu.Lock()
			r.readyTerm = term
			r.mu.Unlock()
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(retryPause):
		}
	}
}

// Reset forgets the caught-up term, e.g. when leadership is lost. IsLeader
// is false until the next successful CatchUp.
func (r *Readiness) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.readyTerm = 0
}
