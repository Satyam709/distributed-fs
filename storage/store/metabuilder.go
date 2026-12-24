package store

import (
	"crypto/sha256"
	"hash"
	"hash/crc32"
	"slices"
)

// BlockSize is the span covered by each per-block CRC32C (64 KiB).
const BlockSize = 64 << 10

// castagnoli is the CRC32C polynomial table used for block checksums.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// BlockCRC returns the CRC32C (Castagnoli) of one block.
func BlockCRC(block []byte) uint32 {
	return crc32.Checksum(block, castagnoli)
}

// MetaBuilder accumulates a chunk's ChunkMeta — its SHA-256, size and one
// CRC32C per BlockSize block — as the chunk's bytes are written to it.
// It is an io.Writer and never fails.
type MetaBuilder struct {
	sha  hash.Hash
	size int64
	crcs []uint32
	// crc and fill describe the current, not yet complete block.
	crc  uint32
	fill int
}

// NewMetaBuilder returns an empty MetaBuilder.
func NewMetaBuilder() *MetaBuilder {
	return &MetaBuilder{sha: sha256.New()}
}

// Write feeds p into the running checksums.
func (b *MetaBuilder) Write(p []byte) (int, error) {
	written := len(p)
	b.sha.Write(p)
	b.size += int64(written)
	for len(p) > 0 {
		n := min(len(p), BlockSize-b.fill)
		b.crc = crc32.Update(b.crc, castagnoli, p[:n])
		b.fill += n
		p = p[n:]
		if b.fill == BlockSize {
			b.crcs = append(b.crcs, b.crc)
			b.crc, b.fill = 0, 0
		}
	}
	return written, nil
}

// SHA256 returns the SHA-256 of everything written so far.
func (b *MetaBuilder) SHA256() []byte {
	return b.sha.Sum(nil)
}

// Size returns the number of bytes written so far.
func (b *MetaBuilder) Size() int64 {
	return b.size
}

// Meta returns the ChunkMeta of everything written so far; a trailing
// partial block gets its own CRC. The builder stays usable.
func (b *MetaBuilder) Meta() ChunkMeta {
	crcs := slices.Clone(b.crcs)
	if b.fill > 0 {
		crcs = append(crcs, b.crc)
	}
	return ChunkMeta{
		SHA256:    b.SHA256(),
		Size:      b.size,
		BlockSize: BlockSize,
		BlockCRCs: crcs,
	}
}
