// Package pipeline implements the client side of the WriteChunk protocol:
// pipelined chain replication of one chunk through a chain of storage nodes.
// The protocol rules are documented in proto/storage/v1/storage.proto.
package pipeline

import (
	"hash/crc32"
	"io"
	"time"
)

const (
	// PacketSize is the largest data payload of one DataPacket. It equals
	// store.BlockSize; this package must not import storage packages.
	PacketSize = 64 << 10
	// DefaultWindow is the default number of packets in flight (sent but
	// not yet acked).
	DefaultWindow = 16
	// DefaultAckTimeout is how long the oldest unacked packet may wait for
	// its ack.
	DefaultAckTimeout = 30 * time.Second
	// MaxChainLength bounds a chain: the receiving node plus at most 7
	// downstream nodes.
	MaxChainLength = 8
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// CRC returns the CRC32C (Castagnoli) checksum of data.
func CRC(data []byte) uint32 {
	return crc32.Checksum(data, castagnoli)
}

// Source yields a chunk's packets in order. Every packet but the last holds
// 1 to PacketSize bytes; the last may be empty and has last set. The
// returned slice must stay valid until the next call to Next. Next is not
// interruptible, so it should return promptly.
type Source interface {
	Next() (data []byte, last bool, err error)
}

// BytesSource yields data in PacketSize slices. Empty data yields a single
// empty last packet.
func BytesSource(data []byte) Source {
	return &bytesSource{data: data}
}

type bytesSource struct {
	data []byte
	done bool
}

func (s *bytesSource) Next() ([]byte, bool, error) {
	if s.done {
		return nil, true, io.EOF
	}
	n := min(len(s.data), PacketSize)
	p := s.data[:n]
	s.data = s.data[n:]
	s.done = len(s.data) == 0
	return p, s.done, nil
}
