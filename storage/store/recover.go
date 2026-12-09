package store

import (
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
//     is hashed and re-indexed with its SHA-256 and block CRCs;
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
// sits at its canonical shard path, keyed by chunk id. tempDir, the
// quarantine directory and any file that is not a correctly placed .chunk
// file (index DB, node id, strays) are skipped.
func (ds *DiskStore) scanChunkFiles() (map[string]uint64, error) {
	skipDirs := make(map[string]bool, 2)
	for _, dir := range []string{ds.tempDir, ds.quarantineDir()} {
		abs, err := filepath.Abs(dir)
		if err != nil {
			return nil, err
		}
		skipDirs[abs] = true
	}

	sizes := make(map[string]uint64)
	err := filepath.WalkDir(ds.rootDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if abs, err := filepath.Abs(path); err == nil && skipDirs[abs] {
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

// reindex computes the full ChunkMeta of chunkId's file and records it in
// the index.
func (ds *DiskStore) reindex(chunkId string) error {
	path, err := ds.PathForChunk(chunkId)
	if err != nil {
		return err
	}
	meta, err := metaOfFile(path)
	if err != nil {
		return err
	}
	if err := ds.checksumStore.Put(chunkId, EncodeChunkMeta(meta)); err != nil {
		return err
	}
	ds.logger.Info("Recover: re-indexed chunk file without index entry", slog.String("chunkId", chunkId))
	return nil
}

// metaOfFile returns the ChunkMeta of the file at path, streaming its
// contents.
func metaOfFile(path string) (ChunkMeta, error) {
	f, err := os.Open(path)
	if err != nil {
		return ChunkMeta{}, err
	}
	defer func() { _ = f.Close() }() // read-only: a close error loses nothing
	b := NewMetaBuilder()
	if _, err := io.Copy(b, f); err != nil {
		return ChunkMeta{}, err
	}
	return b.Meta(), nil
}
