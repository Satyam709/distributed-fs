package service

import (
	"slices"
	"sync"

	"github.com/satyam709/distributed-fs/storage/store"
)

var _ store.ChangeListener = (*Journal)(nil)

// defaultJournalLimit caps the pending changes a Journal holds, e.g. while
// metadata is unreachable. Past it the journal is cleared and a full block
// report takes its place.
const defaultJournalLimit = 100_000

// Journal collects the chunk changes made since the last heartbeat so they
// can be sent as an incremental block report. It keeps only each chunk's
// latest change: an add followed by a remove nets to a remove, and vice
// versa. The store calls it under its own lock, so every method is cheap and
// never calls back into the store.
type Journal struct {
	mu sync.Mutex
	// pending maps a chunk id to true if it was last added, false if it was
	// last removed.
	pending map[string]bool
	// overflowed is set when pending outgrew limit and was cleared; the
	// changes it held must be recovered by a full block report.
	overflowed bool
	limit      int
}

func NewJournal() *Journal {
	return &Journal{pending: make(map[string]bool), limit: defaultJournalLimit}
}

// ChunkAdded records that id is now stored.
func (j *Journal) ChunkAdded(id string) { j.set(id, true) }

// ChunkRemoved records that id is no longer stored.
func (j *Journal) ChunkRemoved(id string) { j.set(id, false) }

// ChunkAbsent records that id was found not to be stored, unless a change to
// id is already pending: that change happened after the store was checked
// (Drain runs on the same goroutine as the caller) and is the newer truth.
func (j *Journal) ChunkAbsent(id string) { j.setIfQuiet(id, false) }

// Drain returns the pending changes, each list sorted, and empties the
// journal. needFull reports that changes were discarded because the journal
// overflowed: the caller must send a full block report taken after this
// Drain.
func (j *Journal) Drain() (added, removed []string, needFull bool) {
	j.mu.Lock()
	pending, needFull := j.pending, j.overflowed
	j.pending, j.overflowed = make(map[string]bool), false
	j.mu.Unlock()

	for id, isAdd := range pending {
		if isAdd {
			added = append(added, id)
		} else {
			removed = append(removed, id)
		}
	}
	slices.Sort(added)
	slices.Sort(removed)
	return added, removed, needFull
}

// Restore re-queues changes returned by Drain that were never delivered.
// A change recorded since the Drain is newer and wins over a restored one.
func (j *Journal) Restore(added, removed []string) {
	for _, id := range added {
		j.setIfQuiet(id, true)
	}
	for _, id := range removed {
		j.setIfQuiet(id, false)
	}
}

// set records id's latest change.
func (j *Journal) set(id string, isAdd bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.putLocked(id, isAdd)
}

// setIfQuiet records a change for id only if none is pending.
func (j *Journal) setIfQuiet(id string, isAdd bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.pending[id]; ok {
		return
	}
	j.putLocked(id, isAdd)
}

func (j *Journal) putLocked(id string, isAdd bool) {
	j.pending[id] = isAdd
	if len(j.pending) > j.limit {
		clear(j.pending)
		j.overflowed = true
	}
}
