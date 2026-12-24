package chunk

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"os"

	errordfs "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/store"
)

const DefaultFrameSize = 32 * 1024 // 32 KiB — one frame over the stream

// ErrChunkNotFound is returned by NewChunkReader when the chunk does not exist.
var ErrChunkNotFound = errordfs.ErrChunkNotFound

// WholeChunk is the ErrCorruptBlock index reported when a chunk without
// block CRCs fails its whole-chunk SHA-256 check.
const WholeChunk = -1

// ErrCorruptBlock reports that a stored chunk's bytes do not match the
// metadata recorded when it was committed.
type ErrCorruptBlock struct {
	// Index is the first block that failed verification: its CRC32C did not
	// match, or the file ended before it was complete. It is WholeChunk for
	// a chunk without block CRCs.
	Index int
}

func (e ErrCorruptBlock) Error() string {
	if e.Index == WholeChunk {
		return "chunk failed its SHA-256 check"
	}
	return fmt.Sprintf("chunk block %d is corrupt", e.Index)
}

// Frame is one unit of streaming data returned by ChunkReader.Next.
//
// Checksum is the SHA-256 of this frame's Data only (not cumulative across
// frames). The receiver can verify each frame independently as it arrives
// rather than buffering the whole chunk — providing immediate corruption
// detection mid-stream.
type Frame struct {
	Data     []byte
	Checksum []byte // SHA-256(Data) for this frame only
	IsLast   bool
}

// ChunkReader streams a committed chunk from disk in fixed-size frames,
// verifying the bytes against the chunk's recorded metadata as it goes:
//
//   - With block CRCs, frames hold whole blocks and every block's CRC32C is
//     checked before its frame is returned.
//   - Without (legacy chunks), the whole-chunk SHA-256 is checked before the
//     last frame is returned.
//
// Either way, corrupt data yields ErrCorruptBlock instead of a frame.
//
// Usage:
//
//	r, err := NewChunkReader(id, store, 0)
//	defer r.Close()
//	for {
//	    frame, err := r.Next()
//	    if err == io.EOF { break }
//	    // process frame ...
//	    if frame.IsLast { break }
//	}
type ChunkReader struct {
	chunkId   string
	file      *os.File
	frameSize int
	meta      store.ChunkMeta
	// size is the number of bytes to stream and offset how many have been
	// returned so far.
	size   int64
	offset int64
	// sha accumulates the legacy whole-chunk hash; nil with block CRCs.
	sha    hash.Hash
	logger *logging.CLogger
}

// NewChunkReader opens the chunk identified by chunkId from s for reading.
//
//   - Returns ErrChunkNotFound when the chunk is absent from the store and
//     ErrCorruptBlock when the file's size disagrees with its metadata.
//   - Pass frameSize=0 to use the default frame size (32 KiB per the design
//     doc). For a chunk with block CRCs the frame size is rounded up to a
//     multiple of its block size.
//   - The caller must call Close when done to release the file descriptor.
func NewChunkReader(chunkId string, s store.Store, frameSize int) (*ChunkReader, error) {
	if chunkId == "" {
		return nil, store.InvalidChunkId
	}
	if s == nil {
		return nil, errors.New("ChunkReader: store must not be nil")
	}

	meta, err := s.Meta(chunkId)
	if err != nil {
		if errors.Is(err, errordfs.ErrChunkNotFound) {
			return nil, ErrChunkNotFound
		}
		return nil, err
	}

	absChunkPath, err := s.PathForChunk(chunkId)
	if err != nil {
		return nil, err
	}

	logger := logging.NewCLogger().With(
		slog.String("component", "ChunkReader"),
		slog.String("chunkId", chunkId),
	)

	f, err := os.Open(absChunkPath)
	if err != nil {
		logger.Error("NewChunkReader: failed to open chunk file", err,
			slog.String("path", absChunkPath))
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	cr := &ChunkReader{
		chunkId:   chunkId,
		file:      f,
		frameSize: frameSize,
		meta:      meta,
		size:      info.Size(),
		logger:    logger,
	}
	if cr.frameSize <= 0 {
		cr.frameSize = DefaultFrameSize
	}
	if cr.hasBlockCRCs() {
		bs := int(meta.BlockSize)
		cr.frameSize = (cr.frameSize + bs - 1) / bs * bs
		if info.Size() != meta.Size {
			_ = f.Close()
			return nil, ErrCorruptBlock{Index: int(min(info.Size(), meta.Size) / int64(bs))}
		}
	} else {
		cr.sha = sha256.New()
	}

	logger.Info("ChunkReader ready", slog.String("path", absChunkPath))
	return cr, nil
}

// Next reads, verifies and returns the next frame of the chunk.
//
// Return values:
//   - (frame, nil)            — a verified frame; check frame.IsLast to know
//     if it is the final one.
//   - (Frame{}, io.EOF)       — the stream is fully consumed.
//   - (Frame{}, ErrCorruptBlock) — the stored bytes failed verification.
//   - (Frame{}, err)          — an I/O error occurred; the reader should be
//     closed.
func (cr *ChunkReader) Next() (Frame, error) {
	remaining := cr.size - cr.offset
	if remaining == 0 {
		return Frame{}, io.EOF
	}

	data := make([]byte, min(int64(cr.frameSize), remaining))
	if _, err := io.ReadFull(cr.file, data); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			// The file shrank after it was opened.
			return Frame{}, cr.corruptAt(cr.offset)
		}
		return Frame{}, err
	}
	isLast := cr.offset+int64(len(data)) == cr.size

	if err := cr.verify(data, isLast); err != nil {
		cr.logger.Error("Next: verification failed", err, slog.Int64("offset", cr.offset))
		return Frame{}, err
	}
	cr.offset += int64(len(data))

	h := sha256.Sum256(data)
	cr.logger.Debug("Next: frame dispatched",
		slog.Int("frameBytes", len(data)),
		slog.Bool("isLast", isLast),
	)
	return Frame{Data: data, Checksum: h[:], IsLast: isLast}, nil
}

// verify checks the frame data read at the current offset.
func (cr *ChunkReader) verify(data []byte, isLast bool) error {
	if !cr.hasBlockCRCs() {
		cr.sha.Write(data)
		if isLast && !bytes.Equal(cr.sha.Sum(nil), cr.meta.SHA256) {
			return ErrCorruptBlock{Index: WholeChunk}
		}
		return nil
	}

	bs := int(cr.meta.BlockSize)
	first := int(cr.offset / int64(bs))
	for i := 0; i*bs < len(data); i++ {
		block := data[i*bs : min((i+1)*bs, len(data))]
		if store.BlockCRC(block) != cr.meta.BlockCRCs[first+i] {
			return ErrCorruptBlock{Index: first + i}
		}
	}
	return nil
}

// corruptAt returns the ErrCorruptBlock for a failure at byte offset.
func (cr *ChunkReader) corruptAt(offset int64) error {
	if !cr.hasBlockCRCs() {
		return ErrCorruptBlock{Index: WholeChunk}
	}
	return ErrCorruptBlock{Index: int(offset / int64(cr.meta.BlockSize))}
}

// hasBlockCRCs reports whether the chunk was committed with block CRCs.
func (cr *ChunkReader) hasBlockCRCs() bool {
	return cr.meta.BlockSize > 0
}

// Close releases the underlying file descriptor.  Safe to call multiple times.
func (cr *ChunkReader) Close() {
	if cr.file != nil {
		_ = cr.file.Close()
		cr.file = nil
	}
}
