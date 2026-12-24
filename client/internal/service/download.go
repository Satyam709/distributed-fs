package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/satyam709/distributed-fs/client/internal/dfsclientconfig"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
	"github.com/satyam709/distributed-fs/internal/checksum"
)

// DownloadResult contains the outcome of a download operation.
type DownloadResult struct {
	FileID     string
	FileName   string
	TotalSize  int64
	OutputPath string
	Error      error
}

// DownloadService orchestrates file downloads using metadata and storage clients.
type DownloadService struct {
	cfg      *dfsclientconfig.Config
	metadata metadataclient.Client
	storage  storageclient.Client
}

// NewDownloadService creates a DownloadService with all required dependencies.
func NewDownloadService(
	cfg *dfsclientconfig.Config,
	meta metadataclient.Client,
	storage storageclient.Client,
) *DownloadService {
	return &DownloadService{
		cfg:      cfg,
		metadata: meta,
		storage:  storage,
	}
}

// ResolveOutputPath returns where a download of remoteName goes. An empty
// out means outputDir, and an out that is an existing directory means that
// directory; either way the file takes remoteName's base name. Any other
// out is the path itself.
func ResolveOutputPath(outputDir, remoteName, out string) string {
	if out == "" {
		return filepath.Join(outputDir, filepath.Base(remoteName))
	}
	if info, err := os.Stat(out); err == nil && info.IsDir() {
		return filepath.Join(out, filepath.Base(remoteName))
	}
	return out
}

// Download performs the full download flow:
//  1. StatFile (lookup by name) → file info + chunk list with replica addresses
//  2. Pre-allocate a temp file next to outputPath to full size
//  3. Parallel download with semaphore (N concurrent)
//  4. Checksum verification per chunk
//  5. Replica failover on error
//  6. Fsync the temp file and rename it over outputPath
//
// On failure the temp file is removed and any file already at outputPath
// is left untouched.
func (s *DownloadService) Download(ctx context.Context, fileName string, outputPath string, progress ProgressCallback) (_ *DownloadResult, err error) {
	// --- Step 1: Get file metadata ---
	fileInfo, chunks, err := s.metadata.GetFileByName(ctx, fileName)
	if err != nil {
		return nil, fmt.Errorf("download: failed to get file metadata: %w", err)
	}

	if len(chunks) == 0 {
		return nil, fmt.Errorf("download: file %q has no chunks", fileName)
	}

	// Sort chunks by index to ensure correct assembly
	sort.Slice(chunks, func(i, j int) bool {
		return chunks[i].ChunkIndex < chunks[j].ChunkIndex
	})

	// --- Step 2: Pre-allocate a temp file beside the output ---
	outFile, err := createTempBeside(outputPath)
	if err != nil {
		return nil, fmt.Errorf("download: failed to create temp file: %w", err)
	}
	tmpPath := outFile.Name()
	defer func() {
		_ = outFile.Close()
		if err != nil {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := outFile.Truncate(fileInfo.FileSize); err != nil {
		return nil, fmt.Errorf("download: failed to pre-allocate file: %w", err)
	}

	// --- Step 3: Parallel download ---
	var (
		wg        sync.WaitGroup
		semaphore = make(chan struct{}, s.cfg.MaxParallelDownloads)
		done      atomic.Int32
		failed    atomic.Int32
		errOnce   sync.Once
		firstErr  error
	)

	total := len(chunks)

	for _, chunk := range chunks {
		wg.Add(1)
		semaphore <- struct{}{} // Acquire slot

		go func(c metadataclient.ChunkInfo) {
			defer wg.Done()
			defer func() { <-semaphore }() // Release slot

			err := s.downloadChunkWithFailover(ctx, outFile, c, fileInfo.ChunkSize)
			if err != nil {
				failed.Add(1)
				errOnce.Do(func() { firstErr = err })
				log.Printf("download: chunk %d (%s) failed: %v", c.ChunkIndex, c.ChunkID, err)
				if progress != nil {
					progress(c.ChunkIndex, total, 0, err)
				}
				return
			}

			done.Add(1)
			if progress != nil {
				progress(c.ChunkIndex, total, c.Size, nil)
			}
		}(chunk)
	}

	wg.Wait()

	result := &DownloadResult{
		FileID:     fileInfo.FileID,
		FileName:   fileInfo.FileName,
		TotalSize:  fileInfo.FileSize,
		OutputPath: outputPath,
	}

	if failed.Load() > 0 {
		result.Error = fmt.Errorf("download: %d/%d chunks failed: %w", failed.Load(), total, firstErr)
		return result, result.Error
	}

	// --- Step 6: Make the download durable, then put it in place ---
	// Replacing a file keeps its mode, as truncating it in place would.
	if existing, statErr := os.Stat(outputPath); statErr == nil && existing.Mode().IsRegular() {
		if err := outFile.Chmod(existing.Mode().Perm()); err != nil {
			result.Error = fmt.Errorf("download: failed to set temp file mode: %w", err)
			return result, result.Error
		}
	}
	if err := outFile.Sync(); err != nil {
		result.Error = fmt.Errorf("download: failed to sync temp file: %w", err)
		return result, result.Error
	}
	if err := outFile.Close(); err != nil {
		result.Error = fmt.Errorf("download: failed to close temp file: %w", err)
		return result, result.Error
	}
	if err := os.Rename(tmpPath, outputPath); err != nil {
		result.Error = fmt.Errorf("download: failed to rename temp file to %s: %w", outputPath, err)
		return result, result.Error
	}

	return result, nil
}

// createTempBeside creates a new file named "."+base(path)+".dfs-<random>"
// in path's directory. Unlike os.CreateTemp, which uses 0600, it creates
// the file with 0666 so the umask applies, as it does for os.Create.
func createTempBeside(path string) (*os.File, error) {
	prefix := filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".dfs-")
	for range 10000 {
		f, err := os.OpenFile(prefix+strconv.FormatUint(uint64(rand.Uint32()), 10), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o666)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		return f, err
	}
	return nil, fmt.Errorf("no unused temp file name with prefix %s", prefix)
}

// downloadChunkWithFailover tries each replica in order until one succeeds.
// Verifies checksum after download if available.
func (s *DownloadService) downloadChunkWithFailover(ctx context.Context, outFile *os.File, chunk metadataclient.ChunkInfo, chunkSize int64) error {
	if len(chunk.Replicas) == 0 {
		return fmt.Errorf("no replicas available for chunk %s", chunk.ChunkID)
	}

	var lastErr error
	for _, addr := range chunk.Replicas {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		data, err := s.storage.GetChunk(ctx, addr, chunk.ChunkID)
		if err != nil {
			lastErr = err
			log.Printf("download: replica %s failed for chunk %s, trying next: %v", addr, chunk.ChunkID, err)
			continue
		}

		// Verify checksum if we have one from metadata
		if len(chunk.Checksum) > 0 {
			computed := checksum.Compute(data)
			if !bytes.Equal(computed, chunk.Checksum) {
				lastErr = fmt.Errorf("checksum mismatch for chunk %s from %s: got %x, want %x",
					chunk.ChunkID, addr, computed, chunk.Checksum)
				log.Printf("download: %v", lastErr)
				continue
			}
		}

		// Write to correct offset (thread-safe, no coordination needed)
		offset := int64(chunk.ChunkIndex) * chunkSize
		if _, err := outFile.WriteAt(data, offset); err != nil {
			return fmt.Errorf("failed to write chunk %s at offset %d: %w", chunk.ChunkID, offset, err)
		}

		return nil // Success
	}

	return fmt.Errorf("all replicas failed for chunk %s (index %d): %w", chunk.ChunkID, chunk.ChunkIndex, lastErr)
}
