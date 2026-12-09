package store

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"
	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	"golang.org/x/sys/unix"
)

type DiskStore struct {
	// rootDir is the base directory path where all chunks are stored
	rootDir string

	// tempDir holds in-progress chunk files. It must be on the same
	// filesystem as rootDir (Commit renames across them) and must be neither
	// rootDir nor an ancestor of it, because Recover purges it.
	tempDir string

	// splitLevel determines the depth of directory sharding for chunk storage.
	// For example, with splitLevel=2, a chunk named "adwjij2jj424" is stored at
	// rootDir/ad/wj/adwjij2jj424.chunk, distributing chunks across subdirectories
	// to avoid filesystem performance issues with too many files in a single directory
	splitLevel uint16

	checksumStore ChecksumIndexStore[[]byte]

	// capacityLimit caps the bytes the store may hold. 0 means the store is
	// limited only by the free space of the filesystem under rootDir.
	capacityLimit uint64

	// mu guards usedSpace, reserved and committing.
	// Commit and Quarantine hold it only to claim a chunk id and to settle;
	// their file I/O runs outside the lock.
	mu        sync.RWMutex
	usedSpace uint64
	// reserved counts bytes of in-flight commits that passed the capacity
	// check but are not yet part of usedSpace.
	reserved uint64
	// committing holds the ids of chunks with a commit or quarantine in
	// flight.
	committing map[string]struct{}

	// listener is told about added and removed chunks, under mu.
	listener ChangeListener

	logger *logging.CLogger
}

// DiskStoreBuilder
type DiskStoreOptions func(*DiskStore)

var (
	// a compile-time check to ensure we implement the store interface correctly
	_ Store = (*DiskStore)(nil)
)

const (
	DIR_SHARD_LEVEL = 2

	chunkFileExt = ".chunk"
	tempFileExt  = ".tmp"
)

// Sentinel errors — canonical definitions live in internal/errors; these
// aliases are kept for backward-compatibility with existing store-internal
// code (e.g. disk_store_test.go).
var (
	InvalidChunkId      = dfserrors.ErrInvalidChunkId
	ChunkNotFound       = dfserrors.ErrChunkNotFound
	FailedToDeleteChunk = dfserrors.ErrFailedToDelete
	VerifyFailed        = dfserrors.ErrVerifyFailed
	InsufficientSpace   = dfserrors.ErrInsufficientSpace
	ErrChunkExists      = dfserrors.ErrChunkExists
	ErrCommitInProgress = dfserrors.ErrCommitInProgress
)

// WithRootDir sets the root directory for the DiskStore.
func WithRootDir(dir string) DiskStoreOptions {
	return func(ds *DiskStore) {
		ds.rootDir = dir
	}
}

// WithTempDir sets the directory for in-progress chunk files. It defaults to
// <rootDir>/tmp and must be neither rootDir nor an ancestor of it.
func WithTempDir(dir string) DiskStoreOptions {
	return func(ds *DiskStore) {
		ds.tempDir = dir
	}
}

// WithSplitLevel sets the directory sharding depth.
func WithSplitLevel(level uint16) DiskStoreOptions {
	return func(ds *DiskStore) {
		ds.splitLevel = level
	}
}

// WithCapacityLimit caps the bytes the store may hold. 0 (the default)
// leaves the store limited only by the filesystem's free space.
func WithCapacityLimit(bytes uint64) DiskStoreOptions {
	return func(ds *DiskStore) {
		ds.capacityLimit = bytes
	}
}

// WithChecksumStore injects the checksum index implementation.
func WithChecksumStore(cs ChecksumIndexStore[[]byte]) DiskStoreOptions {
	return func(ds *DiskStore) {
		ds.checksumStore = cs
	}
}

// WithDiskStoreLogger injects a logger into the DiskStore.
func WithDiskStoreLogger(l *logging.CLogger) DiskStoreOptions {
	return func(ds *DiskStore) {
		ds.logger = l
	}
}

// NewDiskStore constructs a DiskStore with sensible defaults:
//   - rootDir = "." (current directory)
//   - tempDir = <rootDir>/tmp
//   - splitLevel = DIR_SHARD_LEVEL (2)
//   - no capacity limit (filesystem-limited)
//
// Callers must supply a checksumStore via WithChecksumStore and call
// checksumStore.Open() before using the DiskStore, then call Recover before
// serving traffic.
func NewDiskStore(opts ...DiskStoreOptions) (*DiskStore, error) {
	ds := &DiskStore{
		rootDir:    ".",
		splitLevel: DIR_SHARD_LEVEL,
		committing: make(map[string]struct{}),
		listener:   noopListener{},
		logger:     logging.NewCLogger(),
	}
	ds.logger = ds.logger.With(slog.String("component", "DiskStore"))

	for _, opt := range opts {
		opt(ds)
	}
	if ds.tempDir == "" {
		ds.tempDir = filepath.Join(ds.rootDir, "tmp")
	}

	ds.logger.Info("initialising DiskStore",
		slog.String("rootDir", ds.rootDir),
		slog.String("tempDir", ds.tempDir),
		slog.Uint64("capacityLimitBytes", ds.capacityLimit),
		slog.Int("splitLevel", int(ds.splitLevel)),
	)

	if within, err := isWithin(ds.rootDir, ds.tempDir); err != nil {
		return nil, err
	} else if within {
		return nil, errors.New("DiskStore: tempDir must be neither rootDir nor an ancestor of it (Recover purges tempDir)")
	}

	if err := os.MkdirAll(ds.rootDir, 0700); err != nil {
		ds.logger.Error("failed to create rootDir", err, slog.String("path", ds.rootDir))
		return nil, err
	}
	if err := os.MkdirAll(ds.tempDir, 0700); err != nil {
		ds.logger.Error("failed to create tempDir", err, slog.String("path", ds.tempDir))
		return nil, err
	}

	if ds.checksumStore == nil {
		return nil, errors.New("DiskStore: checksumStore is required — use WithChecksumStore()")
	}

	ds.logger.Info("DiskStore ready")
	return ds, nil
}

// validateChunkId rejects chunk identifiers that are:
//   - empty
//   - shorter than 2*splitLevel (needed for shard path construction)
//   - containing path-separator characters ('/', '\') or the ".." sequence
//
// Any of these conditions returns InvalidChunkId.
func (ds *DiskStore) validateChunkId(chunkId string) error {
	if chunkId == "" {
		return InvalidChunkId
	}
	if len(chunkId) < int(2*ds.splitLevel) {
		return InvalidChunkId
	}
	// Guard against path traversal: reject any '/', '\', or ".." segment.
	if strings.ContainsAny(chunkId, "/\\") || strings.Contains(chunkId, "..") {
		return InvalidChunkId
	}
	return nil
}

// Delete removes a chunk from the disk store.
// It removes the on-disk file, deletes the checksum index entry, and
// decrements usedSpace. Returns ChunkNotFound if the chunk does not exist;
// an indexed chunk whose file has vanished is forgotten first, so it is not
// listed again. Returns ErrCommitInProgress while chunkId is being committed or quarantined,
// so an in-flight commit cannot land after its bytes were already freed.
func (ds *DiskStore) Delete(chunkId string) error {
	ds.logger.Debug("Delete", slog.String("chunkId", chunkId))

	if err := ds.validateChunkId(chunkId); err != nil {
		return err
	}

	ds.mu.Lock()
	defer ds.mu.Unlock()

	if _, busy := ds.committing[chunkId]; busy {
		return ErrCommitInProgress
	}
	if !ds.Exists(chunkId) {
		ds.logger.Debug("Delete: chunk not found", slog.String("chunkId", chunkId))
		return ChunkNotFound
	}

	chunkPath, err := ds.PathForChunk(chunkId)
	if err != nil {
		return err
	}

	info, err := os.Stat(chunkPath)
	if os.IsNotExist(err) {
		return ds.forgetMissingLocked(chunkId)
	}
	if err != nil {
		return err
	}
	fileSize := uint64(info.Size())

	if err := os.Remove(chunkPath); err != nil {
		ds.logger.Error("Delete: os.Remove failed", err, slog.String("path", chunkPath))
		return fmt.Errorf("%w: %v", FailedToDeleteChunk, err)
	}

	// The file is gone, so the chunk is deleted even if its index entry
	// survives; Recover drops such a dangling entry on restart.
	if err := ds.dropIndexEntry(chunkId); err != nil {
		ds.logger.Error("Delete: checksum index removal failed (non-fatal)", err,
			slog.String("chunkId", chunkId))
	}

	ds.freeLocked(fileSize)
	ds.notifyLocked(chunkId, chunkRemoved)

	ds.logger.Info("Delete: chunk removed",
		slog.String("chunkId", chunkId),
		slog.Uint64("freedBytes", fileSize),
		slog.Uint64("usedSpaceBytes", ds.usedSpace),
	)
	return nil
}

// forgetMissingLocked drops the index entry of a chunk whose file has
// vanished, so List and full block reports stop listing it, and returns
// ChunkNotFound. The caller must hold mu.
func (ds *DiskStore) forgetMissingLocked(chunkId string) error {
	meta, metaErr := ds.lookupMeta(chunkId)
	if err := ds.dropIndexEntry(chunkId); err != nil {
		return fmt.Errorf("delete %s: file missing, drop index entry: %w", chunkId, err)
	}
	if metaErr == nil {
		ds.freeLocked(uint64(meta.Size))
	}
	ds.notifyLocked(chunkId, chunkRemoved)
	ds.logger.Warn("Delete: chunk file was missing, index entry dropped", slog.String("chunkId", chunkId))
	return ChunkNotFound
}

// dropIndexEntry deletes chunkId's index entry, retrying once. A missing
// entry is not an error.
func (ds *DiskStore) dropIndexEntry(chunkId string) error {
	var err error
	for range 2 {
		if err = ds.checksumStore.Delete(chunkId); err == nil || errors.Is(err, ErrKeyNotFound) {
			return nil
		}
	}
	return err
}

// List returns all keys in the disk store
func (ds *DiskStore) List() ([]string, error) {
	return ds.checksumStore.GetAll()
}

// Exists checks if a key exists in the disk store
func (ds *DiskStore) Exists(chunkId string) bool {
	err := ds.validateChunkId(chunkId)
	if err != nil {
		return false
	}
	_, err = ds.checksumStore.Get(chunkId)
	return err == nil
}

// Write stores value as chunkId in one call, overwriting any existing chunk.
// It is a convenience for tests and small payloads: it writes directly to the
// shard path without a crash-safe temp file. Uploads go through ChunkWriter
// and Commit instead.
func (ds *DiskStore) Write(chunkId string, value []byte) error {
	ds.logger.Debug("Write", slog.String("chunkId", chunkId), slog.Int("bytes", len(value)))

	if err := ds.validateChunkId(chunkId); err != nil {
		return err
	}

	ds.mu.Lock()
	defer ds.mu.Unlock()

	// Determine the existing file size so we can compute the net delta.
	// If the chunk already exists we subtract the old size before adding the new.
	var existingSize uint64
	if ds.Exists(chunkId) {
		abs, err := ds.PathForChunk(chunkId)
		if err != nil {
			return err
		}
		info, err := os.Stat(abs)
		if err == nil {
			existingSize = uint64(info.Size())
		}
	}

	// Net space required: new bytes minus the bytes that will be freed.
	newSize := uint64(len(value))
	var netDelta uint64
	if newSize > existingSize {
		netDelta = newSize - existingSize
	}

	// Check if we have enough space for the *net* increase.
	diskFree, err := ds.diskAvailable()
	if err != nil {
		return err
	}
	freeSpace := min(ds.capacityHeadroomLocked(), diskFree)
	if netDelta > freeSpace {
		ds.logger.Error("Write: insufficient space", nil,
			slog.String("chunkId", chunkId),
			slog.Uint64("netNeeded", netDelta),
			slog.Uint64("available", freeSpace),
		)
		return InsufficientSpace
	}

	// Get the directory path for this chunk
	dirPath, err := getDirForChunkId(chunkId, ds.splitLevel)
	if err != nil {
		return err
	}

	fullDirPath := filepath.Join(ds.rootDir, dirPath)

	// Create directory structure if it doesn't exist
	if err := os.MkdirAll(fullDirPath, 0755); err != nil {
		ds.logger.Error("Write: failed to create shard dir", err, slog.String("path", fullDirPath))
		return err
	}

	// Write the chunk file
	chunkPath := filepath.Join(fullDirPath, chunkId+chunkFileExt)
	if err := os.WriteFile(chunkPath, value, 0644); err != nil {
		ds.logger.Error("Write: os.WriteFile failed", err, slog.String("path", chunkPath))
		return err
	}

	meta := NewMetaBuilder()
	_, _ = meta.Write(value)
	if err := ds.checksumStore.Put(chunkId, EncodeChunkMeta(meta.Meta())); err != nil {
		ds.logger.Error("Write: checksum put failed", err, slog.String("chunkId", chunkId))
		return err
	}

	// Update used space by the net delta (may be 0 or negative for shrinking overwrites).
	if newSize >= existingSize {
		ds.usedSpace += (newSize - existingSize)
	} else {
		ds.usedSpace -= (existingSize - newSize)
	}
	ds.notifyLocked(chunkId, chunkAdded)

	ds.logger.Info("Write: chunk stored",
		slog.String("chunkId", chunkId),
		slog.Int("bytes", len(value)),
		slog.Uint64("usedSpaceBytes", ds.usedSpace),
	)
	return nil
}

// Read retrieves a value from the disk store
func (ds *DiskStore) Read(chunkId string) ([]byte, error) {
	ds.logger.Debug("Read", slog.String("chunkId", chunkId))

	if err := ds.validateChunkId(chunkId); err != nil {
		return nil, ChunkNotFound
	}

	if !ds.Exists(chunkId) {
		return nil, ChunkNotFound
	}

	chunkPath, err := ds.PathForChunk(chunkId)
	if err != nil {
		return nil, err
	}

	data, err := os.ReadFile(chunkPath)
	if err != nil {
		ds.logger.Error("Read: ReadFile failed", err, slog.String("path", chunkPath))
		return nil, err
	}

	ds.logger.Debug("Read: ok", slog.String("chunkId", chunkId), slog.Int("bytes", len(data)))
	return data, nil
}

// Verify checks the integrity of a key in the disk store
func (ds *DiskStore) Verify(chunkId string) ([]byte, error) {
	ds.logger.Debug("Verify", slog.String("chunkId", chunkId))

	err := ds.validateChunkId(chunkId)
	if err != nil {
		return nil, err
	}

	meta, err := ds.lookupMeta(chunkId)
	if err != nil {
		return nil, err
	}
	data, err := ds.Read(chunkId)
	if err != nil {
		return nil, err
	}
	calculatedHash := sha256.Sum256(data)

	if !bytes.Equal(calculatedHash[:], meta.SHA256) {
		ds.logger.Error("Verify: checksum mismatch", dfserrors.ErrVerifyFailed,
			slog.String("chunkId", chunkId))
		return nil, VerifyFailed
	}

	ds.logger.Debug("Verify: ok", slog.String("chunkId", chunkId))
	return meta.SHA256, nil
}

// Meta returns the metadata recorded for chunkId when it was committed, or
// ChunkNotFound. Chunks indexed before block CRCs existed have only SHA256.
func (ds *DiskStore) Meta(chunkId string) (ChunkMeta, error) {
	if err := ds.validateChunkId(chunkId); err != nil {
		return ChunkMeta{}, err
	}
	return ds.lookupMeta(chunkId)
}

// lookupMeta reads and decodes chunkId's index entry, mapping a missing
// entry to ChunkNotFound.
func (ds *DiskStore) lookupMeta(chunkId string) (ChunkMeta, error) {
	raw, err := ds.checksumStore.Get(chunkId)
	if errors.Is(err, ErrKeyNotFound) {
		return ChunkMeta{}, ChunkNotFound
	}
	if err != nil {
		return ChunkMeta{}, err
	}
	meta, err := DecodeChunkMeta(raw)
	if err != nil {
		return ChunkMeta{}, fmt.Errorf("index entry for %s: %w", chunkId, err)
	}
	return meta, nil
}

// TempPath returns a fresh path <tempDir>/<chunkId>.<uuid>.tmp for staging
// chunkId. Every call yields a distinct path, so concurrent writers of the
// same chunk never share a temp file.
// Returns InvalidChunkId if chunkId fails validation.
func (ds *DiskStore) TempPath(chunkId string) (string, error) {
	if err := ds.validateChunkId(chunkId); err != nil {
		return "", err
	}
	return filepath.Join(ds.tempDir, chunkId+"."+uuid.NewString()+tempFileExt), nil
}

// PathForChunk returns the absolute path on disk for the given chunk.
// For example, with rootDir="/data", chunkId="abcdefgh1234", splitLevel=2:
//
//	/data/ab/cd/abcdefgh1234.chunk
//
// Returns InvalidChunkId if chunkId fails validation (empty, too short,
// contains path separators, or ".." sequences).
func (ds *DiskStore) PathForChunk(chunkId string) (string, error) {
	if err := ds.validateChunkId(chunkId); err != nil {
		return "", err
	}

	shardDir, err := getDirForChunkId(chunkId, ds.splitLevel)
	if err != nil {
		return "", err
	}

	// Return the full absolute path so callers can open the file directly
	// without knowing rootDir.
	absPath := filepath.Join(ds.rootDir, shardDir, chunkId+chunkFileExt)
	return absPath, nil
}

// FreeSpace returns how many more bytes the store can accept: the smaller of
// the remaining capacity limit (if one is set) and the filesystem's free
// space available to unprivileged users.
func (ds *DiskStore) FreeSpace() (uint64, error) {
	ds.mu.RLock()
	headroom := ds.capacityHeadroomLocked()
	ds.mu.RUnlock()

	diskFree, err := ds.diskAvailable()
	if err != nil {
		return 0, err
	}
	return min(headroom, diskFree), nil
}

// freeLocked deducts freed bytes from usedSpace, clamping at zero. The
// caller must hold mu.
func (ds *DiskStore) freeLocked(freed uint64) {
	ds.usedSpace -= min(ds.usedSpace, freed)
}

// capacityHeadroomLocked returns how many more bytes the capacity limit
// admits, counting in-flight reservations, or math.MaxUint64 when no limit
// is set. The caller must hold mu.
func (ds *DiskStore) capacityHeadroomLocked() uint64 {
	if ds.capacityLimit == 0 {
		return math.MaxUint64
	}
	committed := ds.usedSpace + ds.reserved
	if committed >= ds.capacityLimit {
		return 0
	}
	return ds.capacityLimit - committed
}

// diskAvailable returns the free bytes available to unprivileged users on
// the filesystem holding rootDir.
func (ds *DiskStore) diskAvailable() (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(ds.rootDir, &st); err != nil {
		return 0, fmt.Errorf("statfs %s: %w", ds.rootDir, err)
	}
	return st.Bavail * uint64(st.Bsize), nil
}

// Size returns the total size used by the store
func (ds *DiskStore) Size() (uint64, error) {
	ds.mu.RLock()
	defer ds.mu.RUnlock()
	return ds.usedSpace, nil
}

// getDirForChunkId returns the required dir after sharding process
// for example say for chunkid abcdefghijk... and shardLvl = 2
// it returns ab/cd/
func getDirForChunkId(chunkId string, shardLvl uint16) (string, error) {
	if chunkId == "" {
		return "", InvalidChunkId
	}

	pathBuilder := strings.Builder{}
	cid := []byte(chunkId)
	if len(cid) < int(2*shardLvl) {
		return "", InvalidChunkId
	}

	for i := range shardLvl {
		pathBuilder.Write(cid[i*2 : i*2+2])
		pathBuilder.WriteByte('/')
	}

	return pathBuilder.String(), nil
}

// isWithin reports whether path is base itself or lies beneath it, comparing
// absolute, cleaned paths.
func isWithin(path, base string) (bool, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return false, err
	}
	absBase, err := filepath.Abs(base)
	if err != nil {
		return false, err
	}
	rel, err := filepath.Rel(absBase, absPath)
	if err != nil {
		return false, err
	}
	outside := rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator))
	return !outside, nil
}
