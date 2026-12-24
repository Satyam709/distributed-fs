package store

import (
	"crypto/sha256"
	"hash/crc32"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChunkMeta_RoundTrip(t *testing.T) {
	sum := sha256.Sum256([]byte("payload"))
	in := ChunkMeta{
		SHA256:    sum[:],
		Size:      2*BlockSize + 10,
		BlockSize: BlockSize,
		BlockCRCs: []uint32{1, 0xDEADBEEF, 3},
	}

	encoded := EncodeChunkMeta(in)
	assert.Len(t, encoded, 51+4*len(in.BlockCRCs))
	assert.Equal(t, []byte{0x5C, 0xDF, 1}, encoded[:3], "little-endian magic then version")

	out, err := DecodeChunkMeta(encoded)
	require.NoError(t, err)
	assert.Equal(t, in, out)
}

func TestChunkMeta_RoundTripEmptyChunk(t *testing.T) {
	sum := sha256.Sum256(nil)
	in := ChunkMeta{SHA256: sum[:], BlockSize: BlockSize}

	out, err := DecodeChunkMeta(EncodeChunkMeta(in))
	require.NoError(t, err)
	assert.Equal(t, sum[:], out.SHA256)
	assert.Zero(t, out.Size)
	assert.Empty(t, out.BlockCRCs)
}

func TestChunkMeta_LegacyDecode(t *testing.T) {
	sum := sha256.Sum256([]byte("legacy"))

	out, err := DecodeChunkMeta(sum[:])
	require.NoError(t, err)
	assert.Equal(t, ChunkMeta{SHA256: sum[:]}, out)
}

func TestChunkMeta_DecodeRejectsMalformed(t *testing.T) {
	sum := sha256.Sum256([]byte("x"))
	valid := EncodeChunkMeta(ChunkMeta{
		SHA256: sum[:], Size: 10, BlockSize: BlockSize, BlockCRCs: []uint32{7},
	})

	badMagic := append([]byte(nil), valid...)
	badMagic[0] ^= 0xFF
	badVersion := append([]byte(nil), valid...)
	badVersion[2] = 9
	wrongCount := EncodeChunkMeta(ChunkMeta{
		SHA256: sum[:], Size: 2 * BlockSize, BlockSize: BlockSize, BlockCRCs: []uint32{7},
	})

	cases := map[string][]byte{
		"empty":           nil,
		"short":           valid[:20],
		"bad magic":       badMagic,
		"bad version":     badVersion,
		"truncated crcs":  valid[:len(valid)-1],
		"trailing bytes":  append(append([]byte(nil), valid...), 0),
		"crc count wrong": wrongCount,
	}
	for name, b := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := DecodeChunkMeta(b)
			assert.Error(t, err)
		})
	}
}

func TestMetaBuilder_SplitsIntoBlocks(t *testing.T) {
	data := makeChunk(2*BlockSize+100, 'm')
	b := NewMetaBuilder()
	// Feed in uneven pieces so block boundaries fall mid-write.
	for start := 0; start < len(data); start += 10_000 {
		_, _ = b.Write(data[start:min(start+10_000, len(data))])
	}

	meta := b.Meta()
	table := crc32.MakeTable(crc32.Castagnoli)
	want := []uint32{
		crc32.Checksum(data[:BlockSize], table),
		crc32.Checksum(data[BlockSize:2*BlockSize], table),
		crc32.Checksum(data[2*BlockSize:], table),
	}
	sum := sha256.Sum256(data)
	assert.Equal(t, want, meta.BlockCRCs)
	assert.Equal(t, sum[:], meta.SHA256)
	assert.Equal(t, int64(len(data)), meta.Size)
	assert.Equal(t, int32(BlockSize), meta.BlockSize)
}
