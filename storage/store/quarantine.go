package store

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

// quarantineDirName is the directory under rootDir that holds corrupt chunk
// files, kept for inspection. Its entries are named <chunkId>.<unixnano> and
// are never indexed or counted in usedSpace.
const quarantineDirName = "quarantine"

// Quarantine takes chunkId out of service after its content was found
// corrupt: the chunk file is moved to <rootDir>/quarantine/<chunkId>.<unixnano>,
// its index entry is deleted and its bytes are deducted from usedSpace.
//
// It returns ChunkNotFound if chunkId is not stored and ErrCommitInProgress
// while another operation holds chunkId. Like Commit it claims chunkId and
// does its file I/O outside mu. Once the file is out of service the listener
// is told the chunk was removed, even if dropping its index entry fails.
func (ds *DiskStore) Quarantine(chunkId string) error {
	if err := ds.validateChunkId(chunkId); err != nil {
		return err
	}
	if err := ds.claimStored(chunkId); err != nil {
		return err
	}

	size, err := ds.moveToQuarantine(chunkId)
	if err != nil {
		ds.release(chunkId, 0, noChange)
		return fmt.Errorf("quarantine %s: %w", chunkId, err)
	}
	// The file is already out of service, so its bytes are freed even if the
	// index update fails; Recover drops a dangling entry on restart.
	defer ds.release(chunkId, uint64(size), chunkRemoved)

	if err := ds.dropIndexEntry(chunkId); err != nil {
		return fmt.Errorf("quarantine %s: file moved aside but its index entry remains "+
			"(a later Delete or Recover drops it): %w", chunkId, err)
	}
	ds.logger.Warn("Quarantine: chunk taken out of service",
		slog.String("chunkId", chunkId),
		slog.Int64("bytes", size),
	)
	return nil
}

// claimStored claims an indexed chunkId for an operation that removes it.
// The caller must end the claim with release.
func (ds *DiskStore) claimStored(chunkId string) error {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	if _, busy := ds.committing[chunkId]; busy {
		return ErrCommitInProgress
	}
	if !ds.Exists(chunkId) {
		return ChunkNotFound
	}
	ds.committing[chunkId] = struct{}{}
	return nil
}

// moveToQuarantine durably renames chunkId's file into the quarantine
// directory and returns its size. A missing file is not an error: there is
// nothing to move and the size is 0. The caller must hold a claim on chunkId.
//
// The source directory is fsynced before returning so that a crash cannot
// bring the corrupt file back to its chunk path, where Recover would
// re-index it; the caller deletes the index entry only after this.
func (ds *DiskStore) moveToQuarantine(chunkId string) (int64, error) {
	src, err := ds.PathForChunk(chunkId)
	if err != nil {
		return 0, err
	}
	info, err := os.Stat(src)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	dir := ds.quarantineDir()
	if err := mkdirDurable(dir); err != nil {
		return 0, err
	}
	dst := filepath.Join(dir, fmt.Sprintf("%s.%d", chunkId, time.Now().UnixNano()))
	if err := os.Rename(src, dst); err != nil {
		return 0, err
	}
	// The move has happened; a failed fsync only weakens its durability, so
	// it is logged rather than reported as a failed move.
	for _, d := range []string{filepath.Dir(src), dir} {
		if err := syncDir(d); err != nil {
			ds.logger.Error("Quarantine: fsync failed", err, slog.String("dir", d))
		}
	}
	return info.Size(), nil
}

func (ds *DiskStore) quarantineDir() string {
	return filepath.Join(ds.rootDir, quarantineDirName)
}
