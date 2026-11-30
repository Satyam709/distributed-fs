package chunk

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"log/slog"
	"os"

	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/store"
)

// MaxChunkBytes is the largest chunk a storage node accepts (64 MiB), matching
// the client's maximum chunk size.
const MaxChunkBytes = 64 << 20

// Package-level aliases so existing call-sites (tests, server) keep compiling.
var (
	ErrOperationAborted = errors.New("op has been aborted")
	ErrWriterClosed     = errors.New("write over a closed writer")
	ErrChecksumMismatch = dfserrors.ErrChecksumMismatch
	ErrChunkTooLarge    = dfserrors.ErrChunkTooLarge
)

// ChunkWriter streams a chunk into a unique temp file, hashing it as it goes,
// and commits it to the store on Finalize.
type ChunkWriter struct {
	// MaxSize caps the chunk size in bytes; a Write that would exceed it
	// fails with ErrChunkTooLarge. Defaults to MaxChunkBytes.
	MaxSize int64

	filepath string
	file     *os.File
	chunkId  string
	store    store.Store
	isDone   bool
	hasher   hash.Hash
	written  int64
	logger   *logging.CLogger
}

func NewChunkWriter(chunkId string, store store.Store) (*ChunkWriter, error) {
	if chunkId == "" {
		return nil, dfserrors.ErrInvalidChunkId
	}
	if store == nil {
		return nil, errors.New("ChunkWriter: store must not be nil")
	}
	logger := logging.NewCLogger().With(
		slog.String("component", "ChunkWriter"),
		slog.String("chunkId", chunkId),
	)

	tmpPath, err := store.TempPath(chunkId)
	if err != nil {
		return nil, err
	}

	cw := &ChunkWriter{
		MaxSize:  MaxChunkBytes,
		chunkId:  chunkId,
		store:    store,
		filepath: tmpPath,
		hasher:   sha256.New(),
		logger:   logger,
	}

	logger.Debug("creating temp file", slog.String("path", cw.filepath))

	f, err := os.OpenFile(cw.filepath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		logger.Error("failed to create temp file", err, slog.String("path", cw.filepath))
		return nil, err
	}
	cw.file = f

	logger.Info("ChunkWriter ready", slog.String("tempPath", cw.filepath))
	return cw, nil
}

// Write appends data to the temp file. Data is not fsynced here; Finalize
// syncs once before committing.
func (cw *ChunkWriter) Write(data []byte) error {
	if cw.isDone {
		cw.logger.Debug("Write called on closed writer")
		return ErrWriterClosed
	}
	if cw.written+int64(len(data)) > cw.MaxSize {
		cw.logger.Error("Write: chunk too large", ErrChunkTooLarge,
			slog.Int64("written", cw.written),
			slog.Int("frameBytes", len(data)),
			slog.Int64("maxSize", cw.MaxSize),
		)
		return ErrChunkTooLarge
	}

	n, err := cw.file.Write(data)
	if err != nil {
		cw.logger.Error("Write: file write failed", err, slog.Int("attempted", len(data)))
		return err
	}
	cw.hasher.Write(data[:n])
	cw.written += int64(n)

	cw.logger.Debug("Write: frame written",
		slog.Int("frameBytes", n),
		slog.Int64("totalWritten", cw.written),
	)
	return nil
}

// Finalize verifies the checksum, fsyncs the temp file and atomically commits
// the chunk to the store. Called on the last frame. Committing a chunk the
// store already holds with identical content succeeds; different content
// fails with store.ErrChunkExists. Any failure aborts the writer, removing
// the temp file.
func (cw *ChunkWriter) Finalize(expectedChecksum []byte) (err error) {
	if cw.isDone {
		return ErrOperationAborted
	}

	computed := cw.hasher.Sum(nil)

	if !bytes.Equal(computed, expectedChecksum) {
		cw.logger.Error("Finalize: checksum mismatch", dfserrors.ErrChecksumMismatch,
			slog.String("computed", hex.EncodeToString(computed)),
			slog.String("expected", hex.EncodeToString(expectedChecksum)),
		)
		cw.Abort()
		return dfserrors.ErrChecksumMismatch
	}

	// If something else fails, still clean up.
	defer func() {
		if err != nil {
			cw.logger.Error("Finalize: commit failed, aborting", err)
			cw.Abort()
		}
	}()

	if err = cw.file.Sync(); err != nil {
		return err
	}
	if err = cw.file.Close(); err != nil {
		return err
	}
	cw.isDone = true

	err = cw.store.Commit(cw.filepath, cw.chunkId, store.ChunkMeta{
		SHA256: computed,
		Size:   cw.written,
	})
	if err != nil {
		return err
	}

	cw.logger.Info("Finalize: chunk committed", slog.String("chunkId", cw.chunkId))
	return nil
}

// ComputedChecksum returns the running SHA-256 checksum accumulated so far.
// Safe to call at any point; does not finalise the writer.
func (cw *ChunkWriter) ComputedChecksum() []byte {
	return cw.hasher.Sum(nil)
}

// Written returns the number of bytes written so far.
func (cw *ChunkWriter) Written() int64 {
	return cw.written
}

// Abort cleans up the partial temp file when the stream dies mid-transfer.
func (cw *ChunkWriter) Abort() {
	cw.logger.Info("Abort: removing partial temp file", slog.String("path", cw.filepath))
	_ = cw.file.Close()
	_ = os.Remove(cw.filepath)
	cw.isDone = true
}
