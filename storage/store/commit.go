package store

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
)

// Commit moves the fully written temp file at source into the store as
// chunkId and records meta in the index. The store owns the shard layout, so
// the destination is derived from chunkId alone:
//
//	source = <tempDir>/<chunkId>.<uuid>.tmp  →  <rootDir>/ab/cd/<chunkId>.chunk
//
// Commit is idempotent: if chunkId is already stored with meta.SHA256 and its
// file is present with meta.Size bytes, the source is removed and nil is
// returned. A stored copy that is missing or has the wrong size is
// quarantined and replaced by the source. If chunkId is stored with
// different content, ErrChunkExists is returned and the stored chunk is
// untouched. While another commit or a quarantine of chunkId is in
// flight, ErrCommitInProgress is returned. On any error the caller still
// owns source.
//
// Only the capacity reservation and the final accounting run under mu; the
// fsyncs and rename happen outside it so slow disks never stall other
// operations.
func (ds *DiskStore) Commit(source, chunkId string, meta ChunkMeta) error {
	if err := ds.validateChunkId(chunkId); err != nil {
		return err
	}
	if len(meta.SHA256) != sha256.Size {
		return fmt.Errorf("commit %s: SHA256 must be %d bytes, got %d", chunkId, sha256.Size, len(meta.SHA256))
	}
	if err := checkBlockLayout(meta); err != nil {
		return fmt.Errorf("commit %s: %w", chunkId, err)
	}
	info, err := os.Stat(source)
	if err != nil {
		return fmt.Errorf("commit %s: %w", chunkId, err)
	}
	if info.Size() != meta.Size {
		return fmt.Errorf("commit %s: source holds %d bytes, meta says %d", chunkId, info.Size(), meta.Size)
	}
	size := uint64(meta.Size)

	stored, err := ds.reserve(chunkId, meta.SHA256, size)
	if err != nil {
		return err
	}
	if stored {
		return ds.commitDuplicate(source, chunkId, meta)
	}

	err = ds.install(source, chunkId, meta)
	ds.settle(chunkId, size, err == nil)
	if err != nil {
		ds.logger.Error("Commit: failed", err, slog.String("chunkId", chunkId))
		return fmt.Errorf("commit %s: %w", chunkId, err)
	}

	ds.logger.Info("Commit: chunk committed",
		slog.String("chunkId", chunkId),
		slog.Uint64("bytes", size),
	)
	return nil
}

// reserve claims chunkId for an in-flight commit. It reports stored=true,
// reserving no capacity, when the index already holds chunkId with checksum
// sum; otherwise it also reserves size bytes of capacity. Either way the
// caller must end the claim with settle or release.
//
// The source file already occupies its bytes on the filesystem (tempDir and
// rootDir share it), so only the configured capacity limit is checked here;
// statfs headroom is not consumed by a rename.
func (ds *DiskStore) reserve(chunkId string, sum []byte, size uint64) (stored bool, err error) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	if _, busy := ds.committing[chunkId]; busy {
		return false, ErrCommitInProgress
	}

	switch meta, err := ds.lookupMeta(chunkId); {
	case err == nil && bytes.Equal(meta.SHA256, sum):
		ds.committing[chunkId] = struct{}{}
		return true, nil
	case err == nil:
		return false, ErrChunkExists
	case !errors.Is(err, ChunkNotFound):
		return false, err
	}

	if headroom := ds.capacityHeadroomLocked(); size > headroom {
		ds.logger.Error("Commit: insufficient space", nil,
			slog.String("chunkId", chunkId),
			slog.Uint64("needed", size),
			slog.Uint64("available", headroom),
		)
		return false, InsufficientSpace
	}
	ds.reserved += size
	ds.committing[chunkId] = struct{}{}
	return false, nil
}

// commitDuplicate completes a commit whose content the index already holds,
// ending the claim taken by reserve. The index alone is not trusted: the
// stored file must be present with meta.Size bytes. If it is not, the stored
// copy is corrupt, so it is quarantined and source installed in its place.
//
// Identical SHA-256 means identical size, so usedSpace already counts the
// replacement's bytes and a successful replacement leaves it unchanged.
func (ds *DiskStore) commitDuplicate(source, chunkId string, meta ChunkMeta) error {
	dest, err := ds.PathForChunk(chunkId)
	if err != nil {
		ds.release(chunkId, 0, noChange)
		return err
	}
	if info, err := os.Stat(dest); err == nil && info.Size() == meta.Size {
		ds.release(chunkId, 0, chunkAdded)
		if err := os.Remove(source); err != nil && !errors.Is(err, fs.ErrNotExist) {
			ds.logger.Error("Commit: failed to remove duplicate source", err, slog.String("source", source))
		}
		ds.logger.Debug("Commit: identical chunk already stored", slog.String("chunkId", chunkId))
		return nil
	}

	ds.logger.Warn("Commit: stored copy is missing or truncated, replacing it",
		slog.String("chunkId", chunkId))
	if _, err := ds.moveToQuarantine(chunkId); err != nil {
		ds.release(chunkId, 0, noChange)
		return fmt.Errorf("commit %s: quarantine stored copy: %w", chunkId, err)
	}
	if err := ds.install(source, chunkId, meta); err != nil {
		// The stored copy is gone and its replacement failed: forget the
		// chunk entirely rather than index a file that does not exist.
		if delErr := ds.checksumStore.Delete(chunkId); delErr != nil && !errors.Is(delErr, ErrKeyNotFound) {
			ds.logger.Error("Commit: failed to drop index entry", delErr, slog.String("chunkId", chunkId))
		}
		ds.release(chunkId, uint64(meta.Size), chunkRemoved)
		return fmt.Errorf("commit %s: replace stored copy: %w", chunkId, err)
	}
	ds.release(chunkId, 0, chunkAdded)
	ds.logger.Info("Commit: replaced corrupt stored copy", slog.String("chunkId", chunkId))
	return nil
}

// settle ends a claim taken by reserve for a new chunk, moving its reserved
// bytes into usedSpace and telling the listener when the commit succeeded.
func (ds *DiskStore) settle(chunkId string, size uint64, committed bool) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.reserved -= size
	delete(ds.committing, chunkId)
	if committed {
		ds.usedSpace += size
		ds.notifyLocked(chunkId, chunkAdded)
	}
}

// release ends a claim on chunkId that reserved no capacity, deducting freed
// bytes that left the store from usedSpace and telling the listener about c.
func (ds *DiskStore) release(chunkId string, freed uint64, c change) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	delete(ds.committing, chunkId)
	ds.freeLocked(freed)
	ds.notifyLocked(chunkId, c)
}

// install durably moves source to chunkId's path and indexes it with meta.
// It runs without mu; the claim held by the caller keeps other operations on
// chunkId out.
//
// The index entry is written last: a crash before it leaves an unindexed
// chunk file that Recover re-indexes. If install itself fails after the
// rename, the placed file is removed so a commit reported as failed is not
// resurrected by a later Recover.
func (ds *DiskStore) install(source, chunkId string, meta ChunkMeta) error {
	if err := syncFile(source); err != nil {
		return err
	}
	destDir, err := ds.ensureShardDirs(chunkId)
	if err != nil {
		return err
	}
	dest := filepath.Join(destDir, chunkId+chunkFileExt)
	if err := os.Rename(source, dest); err != nil {
		return err
	}
	if err := syncDir(destDir); err != nil {
		_ = os.Remove(dest)
		return err
	}
	if err := ds.checksumStore.Put(chunkId, EncodeChunkMeta(meta)); err != nil {
		_ = os.Remove(dest)
		return err
	}
	return nil
}

// ensureShardDirs creates the shard directories for chunkId under rootDir
// and returns the innermost one.
func (ds *DiskStore) ensureShardDirs(chunkId string) (string, error) {
	dir := ds.rootDir
	for i := range int(ds.splitLevel) {
		dir = filepath.Join(dir, chunkId[2*i:2*i+2])
		if err := mkdirDurable(dir); err != nil {
			return "", err
		}
	}
	return dir, nil
}

// mkdirDurable creates dir if it does not exist, fsyncing its parent so the
// new entry survives a crash. The parent must already exist.
func mkdirDurable(dir string) error {
	switch err := os.Mkdir(dir, 0o755); {
	case err == nil:
		return syncDir(filepath.Dir(dir))
	case errors.Is(err, fs.ErrExist):
		return nil
	default:
		return err
	}
}

// syncFile flushes the file at path to stable storage.
func syncFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// syncDir flushes directory entries (creates, renames) in dir to stable
// storage.
func syncDir(dir string) error {
	return syncFile(dir)
}
