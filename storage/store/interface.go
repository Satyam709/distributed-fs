package store

type Store interface {
	Write(string, []byte) error
	// Commit atomically moves the fully written temp file at sourcePath into
	// the store as chunkId, recording meta in the index.
	//
	// Committing content identical to an already stored chunk removes the
	// source and succeeds; if the stored copy turns out to be missing or of
	// the wrong size it is quarantined and replaced by the source. Different
	// content fails with ErrChunkExists. While another Commit or a
	// Quarantine of chunkId is in flight, Commit fails with
	// ErrCommitInProgress; the caller still owns the source and may retry.
	Commit(sourcePath string, chunkId string, meta ChunkMeta) error
	Read(string) ([]byte, error)
	// Delete removes chunkId. It fails with ChunkNotFound if the chunk is not
	// stored and with ErrCommitInProgress while chunkId is being committed.
	Delete(string) error
	Exists(string) bool
	// TempPath returns a fresh, unique path in the store's temp directory
	// for staging chunkId before Commit.
	TempPath(chunkId string) (string, error)
	// Verify re-hashes the stored chunk and returns its SHA-256, or
	// VerifyFailed if the content no longer matches the index.
	Verify(string) ([]byte, error)
	// Meta returns the metadata recorded for chunkId at commit, or
	// ChunkNotFound.
	Meta(chunkId string) (ChunkMeta, error)
	// Quarantine takes a corrupt chunk out of service: its file is moved
	// aside for inspection and the chunk is forgotten as if deleted. It
	// fails with ChunkNotFound or ErrCommitInProgress like Delete.
	Quarantine(chunkId string) error
	List() ([]string, error)
	FreeSpace() (uint64, error)
	PathForChunk(string) (string, error)
	Size() (uint64, error)
	// Recover reconciles on-disk state with the index after a restart. It
	// must run before the store serves any traffic.
	Recover() (RecoveryReport, error)
}

// ChunkMeta describes a stored chunk's content.
//
// BlockCRCs holds the CRC32C of each consecutive BlockSize-byte block, the
// last of which may be partial. A chunk indexed with only a SHA-256 (legacy)
// has zero BlockSize and no BlockCRCs.
type ChunkMeta struct {
	SHA256    []byte
	Size      int64
	BlockSize int32
	BlockCRCs []uint32
}

// RecoveryReport summarises what Recover repaired.
type RecoveryReport struct {
	// TempRemoved is the number of leftover entries purged from the temp dir.
	TempRemoved int
	// Reindexed is the number of chunk files that had no index entry and
	// were re-indexed from their contents.
	Reindexed int
	// DanglingIndex is the number of index entries dropped because their
	// chunk file was missing.
	DanglingIndex int
	// UsedBytes is the total size of all chunk files after recovery.
	UsedBytes uint64
}

// ChecksumIndexStore is a generic persistent key→value store that maps
// string keys to values of type T.
//
// Implementations must be opened with Open before use and released
// with CleanUp when done.
type ChecksumIndexStore[T any] interface {
	// Open initialises the underlying storage (e.g. opens a DB file).
	Open() error
	// Put writes value under key, overwriting any existing entry.
	Put(string, T) error
	// Get retrieves the value stored under key.
	Get(string) (T, error)
	// GetAll retrieves all the stored keys.
	GetAll() ([]string, error)
	// Delete removes the entry for key. Returns ErrKeyNotFound if the key does
	// not exist and ErrDatabaseNotOpened if Open has not been called.
	Delete(string) error
	// PutAll puts all the keys at once
	PutAll([]KeyValue[T]) error
	// CleanUp releases all resources held by the store.
	CleanUp()
}
type KeyValue[T any] struct {
	Key   string
	Value T
}
