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
// chunkId. The store owns the shard layout, so the destination is derived
// from chunkId alone:
//
//	source = <tempDir>/<chunkId>.<uuid>.tmp  →  <rootDir>/ab/cd/<chunkId>.chunk
//
// Commit is idempotent: if chunkId is already stored with meta.SHA256, the
// source is removed and nil is returned. If it is stored with different
// content, ErrChunkExists is returned and the stored chunk is untouched.
// While another commit of chunkId is in flight, ErrCommitInProgress is
// returned. On any error other than the idempotent case the caller still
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
	info, err := os.Stat(source)
	if err != nil {
		return fmt.Errorf("commit %s: %w", chunkId, err)
	}
	if info.Size() != meta.Size {
		return fmt.Errorf("commit %s: source holds %d bytes, meta says %d", chunkId, info.Size(), meta.Size)
	}
	size := uint64(meta.Size)

	duplicate, err := ds.reserve(chunkId, meta.SHA256, size)
	if err != nil {
		return err
	}
	if duplicate {
		if err := os.Remove(source); err != nil && !errors.Is(err, fs.ErrNotExist) {
			ds.logger.Error("Commit: failed to remove duplicate source", err, slog.String("source", source))
		}
		ds.logger.Debug("Commit: identical chunk already stored", slog.String("chunkId", chunkId))
		return nil
	}

	err = ds.install(source, chunkId, meta.SHA256)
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

// reserve claims chunkId and size bytes of capacity for an in-flight commit.
// It reports duplicate=true, reserving nothing, when chunkId is already
// stored with checksum sum.
//
// The source file already occupies its bytes on the filesystem (tempDir and
// rootDir share it), so only the configured capacity limit is checked here;
// statfs headroom is not consumed by a rename.
func (ds *DiskStore) reserve(chunkId string, sum []byte, size uint64) (duplicate bool, err error) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	if _, busy := ds.committing[chunkId]; busy {
		return false, ErrCommitInProgress
	}

	stored, err := ds.checksumStore.Get(chunkId)
	switch {
	case err == nil && bytes.Equal(stored, sum):
		return true, nil
	case err == nil:
		return false, ErrChunkExists
	case !errors.Is(err, ErrKeyNotFound):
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

// settle releases a reservation taken by reserve, moving its bytes into
// usedSpace when the commit succeeded.
func (ds *DiskStore) settle(chunkId string, size uint64, committed bool) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.reserved -= size
	delete(ds.committing, chunkId)
	if committed {
		ds.usedSpace += size
	}
}

// install durably moves source to chunkId's path and indexes it. It runs
// without mu; the reservation held by the caller keeps other commits of
// chunkId out.
//
// The index entry is written last: a crash before it leaves an unindexed
// chunk file that Recover re-indexes. If install itself fails after the
// rename, the placed file is removed so a commit reported as failed is not
// resurrected by a later Recover.
func (ds *DiskStore) install(source, chunkId string, sum []byte) error {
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
	if err := ds.checksumStore.Put(chunkId, sum); err != nil {
		_ = os.Remove(dest)
		return err
	}
	return nil
}

// ensureShardDirs creates the shard directories for chunkId under rootDir
// and returns the innermost one. The parent of every directory it creates is
// fsynced so the new entry survives a crash.
func (ds *DiskStore) ensureShardDirs(chunkId string) (string, error) {
	dir := ds.rootDir
	for i := range int(ds.splitLevel) {
		child := filepath.Join(dir, chunkId[2*i:2*i+2])
		switch err := os.Mkdir(child, 0o755); {
		case err == nil:
			if err := syncDir(dir); err != nil {
				return "", err
			}
		case !errors.Is(err, fs.ErrExist):
			return "", err
		}
		dir = child
	}
	return dir, nil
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
