package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// Encoded ChunkMeta layout (little-endian), as stored in the chunk index:
//
//	magic      u16  0xDF5C
//	version    u8   1
//	sha256     [32]byte
//	size       i64
//	blockSize  i32
//	n          u32
//	blockCRCs  n × u32
const (
	chunkMetaMagic     uint16 = 0xDF5C
	chunkMetaVersion   uint8  = 1
	chunkMetaHeaderLen        = 2 + 1 + sha256.Size + 8 + 4 + 4
)

// EncodeChunkMeta serialises m for the chunk index. m.SHA256 must be
// sha256.Size bytes; Commit enforces this before encoding.
func EncodeChunkMeta(m ChunkMeta) []byte {
	le := binary.LittleEndian
	buf := make([]byte, 0, chunkMetaHeaderLen+4*len(m.BlockCRCs))
	buf = le.AppendUint16(buf, chunkMetaMagic)
	buf = append(buf, chunkMetaVersion)
	var sum [sha256.Size]byte
	copy(sum[:], m.SHA256)
	buf = append(buf, sum[:]...)
	buf = le.AppendUint64(buf, uint64(m.Size))
	buf = le.AppendUint32(buf, uint32(m.BlockSize))
	buf = le.AppendUint32(buf, uint32(len(m.BlockCRCs)))
	for _, crc := range m.BlockCRCs {
		buf = le.AppendUint32(buf, crc)
	}
	return buf
}

// DecodeChunkMeta parses a value written by EncodeChunkMeta. A legacy value
// holding only a raw SHA-256 decodes to ChunkMeta{SHA256: v}, with no size
// or block CRCs.
func DecodeChunkMeta(b []byte) (ChunkMeta, error) {
	if len(b) == sha256.Size {
		return ChunkMeta{SHA256: bytes.Clone(b)}, nil
	}
	if len(b) < chunkMetaHeaderLen {
		return ChunkMeta{}, fmt.Errorf("chunk meta: %d bytes is too short", len(b))
	}

	le := binary.LittleEndian
	if magic := le.Uint16(b[0:2]); magic != chunkMetaMagic {
		return ChunkMeta{}, fmt.Errorf("chunk meta: bad magic %#04x", magic)
	}
	if v := b[2]; v != chunkMetaVersion {
		return ChunkMeta{}, fmt.Errorf("chunk meta: unsupported version %d", v)
	}
	rest := b[3:]
	m := ChunkMeta{SHA256: bytes.Clone(rest[:sha256.Size])}
	rest = rest[sha256.Size:]
	m.Size = int64(le.Uint64(rest[0:8]))
	m.BlockSize = int32(le.Uint32(rest[8:12]))
	n := le.Uint32(rest[12:16])
	rest = rest[16:]

	if uint64(len(rest)) != 4*uint64(n) {
		return ChunkMeta{}, fmt.Errorf("chunk meta: %d CRC bytes for %d blocks", len(rest), n)
	}
	if n > 0 {
		m.BlockCRCs = make([]uint32, n)
		for i := range m.BlockCRCs {
			m.BlockCRCs[i] = le.Uint32(rest[4*i:])
		}
	}
	if err := checkBlockLayout(m); err != nil {
		return ChunkMeta{}, fmt.Errorf("chunk meta: %w", err)
	}
	return m, nil
}

// checkBlockLayout verifies that m's block CRCs, if any, cover exactly Size
// bytes in BlockSize blocks, the last of which may be partial.
func checkBlockLayout(m ChunkMeta) error {
	if m.Size < 0 {
		return fmt.Errorf("negative size %d", m.Size)
	}
	if len(m.BlockCRCs) == 0 && m.BlockSize == 0 {
		return nil // SHA-256 only
	}
	if m.BlockSize <= 0 {
		return fmt.Errorf("block size %d with %d block CRCs", m.BlockSize, len(m.BlockCRCs))
	}
	bs := int64(m.BlockSize)
	if want := (m.Size + bs - 1) / bs; int64(len(m.BlockCRCs)) != want {
		return fmt.Errorf("%d block CRCs for %d bytes in %d-byte blocks, want %d",
			len(m.BlockCRCs), m.Size, bs, want)
	}
	return nil
}
