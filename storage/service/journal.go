package service

import (
	"slices"
	"sync"

	"github.com/satyam709/distributed-fs/storage/store"
)

var _ store.ChangeListener = (*Journal)(nil)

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
}

func NewJournal() *Journal {
	return &Journal{pending: make(map[string]bool)}
}

// ChunkAdded records that id is now stored.
func (j *Journal) ChunkAdded(id string) { j.record(id, true, true) }

// ChunkRemoved records that id is no longer stored.
func (j *Journal) ChunkRemoved(id string) { j.record(id, false, true) }

// ChunkAbsent records that id was found not to be stored, unless a change to
// id is already pending: that change happened after the store was checked
// (Drain runs on the same goroutine as the caller) and is the newer truth.
func (j *Journal) ChunkAbsent(id string) { j.record(id, false, false) }

// Drain returns the pending changes, each list sorted, and empties the
// journal.
func (j *Journal) Drain() (added, removed []string) {
	j.mu.Lock()
	pending := j.pending
	j.pending = make(map[string]bool)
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
	return added, removed
}

// Restore re-queues changes returned by Drain that were never delivered.
// A change recorded since the Drain is newer and wins over a restored one.
func (j *Journal) Restore(added, removed []string) {
	for _, id := range added {
		j.record(id, true, false)
	}
	for _, id := range removed {
		j.record(id, false, false)
	}
}

func (j *Journal) record(id string, isAdd, overwrite bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, ok := j.pending[id]; ok && !overwrite {
		return
	}
	j.pending[id] = isAdd
}
