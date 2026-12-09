package chunk

import (
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/satyam709/distributed-fs/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const blockSize = store.BlockSize

// writeChunk commits payload through a ChunkWriter, so it carries block CRCs.
func writeChunk(t *testing.T, s store.Store, payload []byte) {
	t.Helper()
	w, err := NewChunkWriter(testChunkId, s)
	require.NoError(t, err)
	require.NoError(t, w.Write(payload))
	sum := sha256.Sum256(payload)
	require.NoError(t, w.Finalize(sum[:]))
}

// commitLegacy commits payload with only its SHA-256, as a chunk stored
// before block CRCs existed.
func commitLegacy(t *testing.T, s store.Store, payload []byte) {
	t.Helper()
	path, err := s.TempPath(testChunkId)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, payload, 0o644))
	sum := sha256.Sum256(payload)
	require.NoError(t, s.Commit(path, testChunkId, store.ChunkMeta{SHA256: sum[:], Size: int64(len(payload))}))
}

// flipByte corrupts the stored chunk file at offset.
func flipByte(t *testing.T, s store.Store, offset int64) {
	t.Helper()
	path, err := s.PathForChunk(testChunkId)
	require.NoError(t, err)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	b := make([]byte, 1)
	_, err = f.ReadAt(b, offset)
	require.NoError(t, err)
	b[0] ^= 0xFF
	_, err = f.WriteAt(b, offset)
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

// readAll drains r, returning the frames read and the first non-EOF error.
func readAll(r *ChunkReader) ([]Frame, error) {
	var frames []Frame
	for {
		f, err := r.Next()
		if errors.Is(err, io.EOF) {
			return frames, nil
		}
		if err != nil {
			return frames, err
		}
		frames = append(frames, f)
		if f.IsLast {
			return frames, nil
		}
	}
}

func openReader(t *testing.T, s store.Store, frameSize int) *ChunkReader {
	t.Helper()
	r, err := NewChunkReader(testChunkId, s, frameSize)
	require.NoError(t, err)
	t.Cleanup(r.Close)
	return r
}

func TestReader_FramesAlignToBlockSize(t *testing.T) {
	s := newTestStore(t)
	payload := patterned(2*blockSize + 100)
	writeChunk(t, s, payload)

	frames, err := readAll(openReader(t, s, 0)) // default 32 KiB rounds up to one block
	require.NoError(t, err)

	require.Len(t, frames, 3)
	assert.Len(t, frames[0].Data, blockSize)
	assert.Len(t, frames[1].Data, blockSize)
	assert.Len(t, frames[2].Data, 100)
	assert.True(t, frames[2].IsLast)
	var got []byte
	for _, f := range frames {
		sum := sha256.Sum256(f.Data)
		assert.Equal(t, sum[:], f.Checksum)
		got = append(got, f.Data...)
	}
	assert.Equal(t, payload, got)
}

func TestReader_FrameSizeRoundsUpToBlockMultiple(t *testing.T) {
	s := newTestStore(t)
	writeChunk(t, s, patterned(3*blockSize))

	frames, err := readAll(openReader(t, s, blockSize+1))
	require.NoError(t, err)
	require.Len(t, frames, 2)
	assert.Len(t, frames[0].Data, 2*blockSize)
	assert.Len(t, frames[1].Data, blockSize)
}

func TestReader_CorruptBlock(t *testing.T) {
	s := newTestStore(t)
	writeChunk(t, s, patterned(3*blockSize))
	flipByte(t, s, blockSize+17)

	frames, err := readAll(openReader(t, s, 0))

	var corrupt ErrCorruptBlock
	require.ErrorAs(t, err, &corrupt)
	assert.Equal(t, 1, corrupt.Index)
	assert.Len(t, frames, 1, "blocks before the corrupt one are still served")
}

func TestReader_TruncatedChunkIsCorrupt(t *testing.T) {
	s := newTestStore(t)
	writeChunk(t, s, patterned(2*blockSize))
	path, err := s.PathForChunk(testChunkId)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, blockSize+5))

	_, err = NewChunkReader(testChunkId, s, 0)

	var corrupt ErrCorruptBlock
	require.ErrorAs(t, err, &corrupt)
	assert.Equal(t, 1, corrupt.Index, "the first block that is short")
}

func TestReader_EmptyChunk(t *testing.T) {
	s := newTestStore(t)
	writeChunk(t, s, nil)

	frames, err := readAll(openReader(t, s, 0))
	require.NoError(t, err)
	assert.Empty(t, frames)
}

func TestReader_LegacyChunkVerifiesSHA256(t *testing.T) {
	s := newTestStore(t)
	payload := patterned(100 * 1024)
	commitLegacy(t, s, payload)

	frames, err := readAll(openReader(t, s, 0))
	require.NoError(t, err)
	assert.Len(t, frames, 4, "legacy chunks keep the requested frame size")
	assert.True(t, frames[3].IsLast)

	flipByte(t, s, 5)
	_, err = readAll(openReader(t, s, 0))
	var corrupt ErrCorruptBlock
	require.ErrorAs(t, err, &corrupt)
	assert.Equal(t, WholeChunk, corrupt.Index)
}

func TestReader_UnknownChunk(t *testing.T) {
	s := newTestStore(t)
	_, err := NewChunkReader(testChunkId, s, 0)
	assert.ErrorIs(t, err, ErrChunkNotFound)
}
