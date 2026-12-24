package reconcile

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"
)

// maxQueuedReports bounds the reports queued for one node. A node that
// overflows it has its queue dropped and is asked for a full report, which
// supersedes everything it would have said.
const maxQueuedReports = 64

// report is one queued block report.
type report struct {
	full           bool
	added, removed []string  // incremental
	all            []string  // full
	reportTime     time.Time // full
}

// Worker applies block reports off the RPC path. Handlers submit reports
// and return at once; a single goroutine applies them with the Reconciler,
// in order per node and round-robin across nodes, and keeps the resulting
// deletes until the node's next heartbeat takes them.
//
// All of its state is leader-local. It is dropped when the worker finds it
// has lost leadership and by Reset, which the caller invokes when a new
// leadership term starts.
type Worker struct {
	rec *Reconciler

	mu       sync.Mutex
	gen      uint64                         // bumped by Reset; discards results of reports taken before it
	queues   map[string][]report            // node ID → its reports, oldest first
	ready    []string                       // nodes with queued reports, in service order
	deletes  map[string]map[string]struct{} // node ID → chunks it should delete
	hadFull  map[string]struct{}            // nodes that sent a full report since the last Reset
	needFull map[string]struct{}            // nodes asked for another one (overflow, revival)

	wake   chan struct{} // capacity 1
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewWorker returns a Worker applying reports with r. Call Start to run it.
func NewWorker(r *Reconciler) *Worker {
	return &Worker{
		rec:      r,
		queues:   make(map[string][]report),
		deletes:  make(map[string]map[string]struct{}),
		hadFull:  make(map[string]struct{}),
		needFull: make(map[string]struct{}),
		wake:     make(chan struct{}, 1),
	}
}

// Start launches the apply loop. It runs until ctx is cancelled or Stop is
// called.
func (w *Worker) Start(ctx context.Context) {
	ctx, w.cancel = context.WithCancel(ctx)
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case <-w.wake:
				w.drain(ctx)
			}
		}
	}()
}

// Stop ends the apply loop and waits for the report being applied. It is
// safe to call more than once, and without Start.
func (w *Worker) Stop() {
	if w.cancel != nil {
		w.cancel()
	}
	w.wg.Wait()
}

// SubmitIncremental queues an incremental report from nodeID (see
// Reconciler.ApplyIncremental).
func (w *Worker) SubmitIncremental(nodeID string, added, removed []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.queues[nodeID]) >= maxQueuedReports {
		w.dropQueueLocked(nodeID)
		w.needFull[nodeID] = struct{}{}
		return
	}
	w.enqueueLocked(nodeID, report{added: slices.Clone(added), removed: slices.Clone(removed)})
}

// SubmitFull queues a full report from nodeID (see Reconciler.ApplyFull).
// It supersedes the node's queued reports and pending deletes, which it
// covers, and answers any request for a full report.
func (w *Worker) SubmitFull(nodeID string, all []string, reportTime time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.dropQueueLocked(nodeID)
	delete(w.deletes, nodeID)
	delete(w.needFull, nodeID)
	w.hadFull[nodeID] = struct{}{}
	w.enqueueLocked(nodeID, report{full: true, all: slices.Clone(all), reportTime: reportTime})
}

// TakeDeletes removes and returns up to limit of the chunks nodeID should
// delete, sorted; the rest wait for a later call. Each pending delete is
// checked again against the current state (Reconciler.Unwanted) and
// dropped if the copy is no longer unwanted.
func (w *Worker) TakeDeletes(nodeID string, limit int) []string {
	var out []string
	for len(out) < limit {
		batch := w.takePending(nodeID, limit-len(out))
		if len(batch) == 0 {
			break
		}
		out = append(out, w.rec.Unwanted(nodeID, batch)...)
	}
	return out
}

// DropDeletes discards nodeID's pending deletes, e.g. once it was found
// dead: its next reports decide afresh.
func (w *Worker) DropDeletes(nodeID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.deletes, nodeID)
}

// takePending removes and returns the n smallest pending deletes of nodeID.
func (w *Worker) takePending(nodeID string, n int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	pending := w.deletes[nodeID]
	if len(pending) == 0 {
		return nil
	}
	ids := slices.Sorted(maps.Keys(pending))
	ids = ids[:min(len(ids), n)]
	for _, id := range ids {
		delete(pending, id)
	}
	if len(pending) == 0 {
		delete(w.deletes, nodeID)
	}
	return ids
}

// RequestFullReport asks nodeID for a full report, e.g. because it was
// revived from dead and its evicted replicas must be restored.
func (w *Worker) RequestFullReport(nodeID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.needFull[nodeID] = struct{}{}
}

// NeedsFullReport reports whether nodeID must send a full report: it has
// sent none since the last Reset (reports queued under an earlier leader
// were dropped although the node had them acknowledged), its queued
// reports overflowed, or one was requested. It stays true until SubmitFull
// receives one, so a request lost with its response is made again.
func (w *Worker) NeedsFullReport(nodeID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, had := w.hadFull[nodeID]
	_, need := w.needFull[nodeID]
	return !had || need
}

// Reset drops every queued report, pending delete and full-report record:
// every node is asked for a full report again.
func (w *Worker) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.gen++
	clear(w.queues)
	w.ready = nil
	clear(w.deletes)
	clear(w.hadFull)
	clear(w.needFull)
}

// Drain applies every queued report, including ones submitted meanwhile.
// It is exported for tests.
func (w *Worker) Drain() {
	w.drain(context.Background())
}

func (w *Worker) drain(ctx context.Context) {
	for ctx.Err() == nil {
		if !w.rec.proposer.IsLeader() {
			w.Reset()
			return
		}
		nodeID, rep, gen, ok := w.next()
		if !ok {
			return
		}
		var deletes []string
		if rep.full {
			deletes = w.rec.ApplyFull(nodeID, rep.all, rep.reportTime)
		} else {
			deletes = w.rec.ApplyIncremental(nodeID, rep.added, rep.removed)
		}
		w.addDeletes(nodeID, deletes, gen)
	}
}

// next pops the oldest report of the next node in service order.
func (w *Worker) next() (nodeID string, rep report, gen uint64, ok bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.ready) == 0 {
		return "", report{}, 0, false
	}
	nodeID, w.ready = w.ready[0], w.ready[1:]
	queue := w.queues[nodeID]
	rep = queue[0]
	if len(queue) == 1 {
		delete(w.queues, nodeID)
	} else {
		w.queues[nodeID] = queue[1:]
		w.ready = append(w.ready, nodeID)
	}
	return nodeID, rep, w.gen, true
}

// addDeletes records deletes for nodeID unless a Reset happened since the
// report was taken.
func (w *Worker) addDeletes(nodeID string, ids []string, gen uint64) {
	if len(ids) == 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if gen != w.gen {
		return
	}
	set := w.deletes[nodeID]
	if set == nil {
		set = make(map[string]struct{}, len(ids))
		w.deletes[nodeID] = set
	}
	for _, id := range ids {
		set[id] = struct{}{}
	}
}

// enqueueLocked appends rep to nodeID's queue and wakes the loop. w.mu must
// be held.
func (w *Worker) enqueueLocked(nodeID string, rep report) {
	if len(w.queues[nodeID]) == 0 {
		w.ready = append(w.ready, nodeID)
	}
	w.queues[nodeID] = append(w.queues[nodeID], rep)
	select {
	case w.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// dropQueueLocked discards nodeID's queued reports. w.mu must be held.
func (w *Worker) dropQueueLocked(nodeID string) {
	if _, ok := w.queues[nodeID]; !ok {
		return
	}
	delete(w.queues, nodeID)
	w.ready = slices.DeleteFunc(w.ready, func(id string) bool { return id == nodeID })
}
