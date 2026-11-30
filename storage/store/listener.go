package store

// ChangeListener is told about every change to the set of stored chunks:
// ChunkAdded after a successful Commit or Write, ChunkRemoved after a
// successful Delete or Quarantine, or a Commit that lost the stored copy it
// was replacing. Recover reports nothing; the full block report sent after
// registration covers recovered state.
//
// DiskStore calls the listener while holding its lock, so events arrive in
// the order the changes took effect and a delete racing a re-commit of the
// same chunk can never be seen out of order. Implementations must therefore
// return quickly and must not call back into the store.
type ChangeListener interface {
	ChunkAdded(id string)
	ChunkRemoved(id string)
}

type noopListener struct{}

func (noopListener) ChunkAdded(string)   {}
func (noopListener) ChunkRemoved(string) {}

// WithChangeListener registers l to be told about added and removed chunks.
// It must be set before Recover. A nil l leaves the store without a
// listener.
func WithChangeListener(l ChangeListener) DiskStoreOptions {
	return func(ds *DiskStore) {
		if l != nil {
			ds.listener = l
		}
	}
}

// change is the listener event, if any, that ends a claim on a chunk.
type change int

const (
	noChange change = iota
	chunkAdded
	chunkRemoved
)

// notifyLocked tells the listener about c. The caller must hold mu.
func (ds *DiskStore) notifyLocked(chunkId string, c change) {
	switch c {
	case chunkAdded:
		ds.listener.ChunkAdded(chunkId)
	case chunkRemoved:
		ds.listener.ChunkRemoved(chunkId)
	}
}
