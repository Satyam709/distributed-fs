package store

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// Recover reconciles the store with what is actually on disk after a restart
// (clean or not) and must run before the store serves traffic:
//
//   - everything in tempDir is deleted: those are writes that never
//     committed;
//   - a chunk file with no index entry (crash between rename and index put)
//     is hashed and re-indexed;
//   - an index entry whose chunk file is missing is dropped;
//   - usedSpace is reset to the total size of the chunk files.
func (ds *DiskStore) Recover() (RecoveryReport, error) {
	ds.mu.Lock()
	defer ds.mu.Unlock()

	var report RecoveryReport
	var err error

	if report.TempRemoved, err = ds.purgeTemp(); err != nil {
		return report, fmt.Errorf("recover: purge %s: %w", ds.tempDir, err)
	}

	onDisk, err := ds.scanChunkFiles()
	if err != nil {
		return report, fmt.Errorf("recover: scan %s: %w", ds.rootDir, err)
	}

	indexed, err := ds.checksumStore.GetAll()
	if err != nil {
		return report, fmt.Errorf("recover: list index: %w", err)
	}
	isIndexed := make(map[string]bool, len(indexed))
	for _, id := range indexed {
		isIndexed[id] = true
		if _, ok := onDisk[id]; ok {
			continue
		}
		if err := ds.checksumStore.Delete(id); err != nil && !errors.Is(err, ErrKeyNotFound) {
			return report, fmt.Errorf("recover: drop dangling index entry %s: %w", id, err)
		}
		report.DanglingIndex++
		ds.logger.Info("Recover: dropped index entry without chunk file", slog.String("chunkId", id))
	}

	for id, size := range onDisk {
		if !isIndexed[id] {
			if err := ds.reindex(id); err != nil {
				return report, fmt.Errorf("recover: reindex %s: %w", id, err)
			}
			report.Reindexed++
		}
		report.UsedBytes += size
	}

	ds.usedSpace = report.UsedBytes
	ds.logger.Info("Recover: complete",
		slog.Int("tempRemoved", report.TempRemoved),
		slog.Int("reindexed", report.Reindexed),
		slog.Int("danglingIndex", report.DanglingIndex),
		slog.Uint64("usedBytes", report.UsedBytes),
	)
	return report, nil
}

// purgeTemp removes every entry in tempDir and returns how many it removed.
func (ds *DiskStore) purgeTemp() (int, error) {
	entries, err := os.ReadDir(ds.tempDir)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(ds.tempDir, e.Name())); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

// scanChunkFiles walks rootDir and returns the size of every chunk file that
// sits at its canonical shard path, keyed by chunk id. tempDir and any file
// that is not a correctly placed .chunk file (index DB, node id, strays) are
// skipped.
func (ds *DiskStore) scanChunkFiles() (map[string]uint64, error) {
	tempDir, err := filepath.Abs(ds.tempDir)
	if err != nil {
		return nil, err
	}

	sizes := make(map[string]uint64)
	err = filepath.WalkDir(ds.rootDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if abs, err := filepath.Abs(path); err == nil && abs == tempDir {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || !strings.HasSuffix(d.Name(), chunkFileExt) {
			return nil
		}
		id := strings.TrimSuffix(d.Name(), chunkFileExt)
		if want, err := ds.PathForChunk(id); err != nil || want != path {
			ds.logger.Debug("Recover: ignoring misplaced chunk file", slog.String("path", path))
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		sizes[id] = uint64(info.Size())
		return nil
	})
	return sizes, err
}

// reindex hashes the chunk file for chunkId and records it in the index.
func (ds *DiskStore) reindex(chunkId string) error {
	path, err := ds.PathForChunk(chunkId)
	if err != nil {
		return err
	}
	sum, err := hashFile(path)
	if err != nil {
		return err
	}
	if err := ds.checksumStore.Put(chunkId, sum); err != nil {
		return err
	}
	ds.logger.Info("Recover: re-indexed chunk file without index entry", slog.String("chunkId", chunkId))
	return nil
}

// hashFile returns the SHA-256 of the file at path, streaming its contents.
func hashFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}
