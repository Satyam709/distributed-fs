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

// ChainAckTimeout returns how long a waiter may wait for the ack of its
// oldest unacked packet from a sub-chain of nodes nodes: base for a single
// node, plus base/2 for every further node, i.e. base + (nodes-1)*base/2.
//
// Every hop of a chain starts its timer for a packet a little after the hop
// above it. With one timeout everywhere the outermost timer would fire first
// and blame a healthy node near the head instead of the hung one further
// down. Scaling the wait with the sub-chain length makes the deepest waiter
// fire first, with a margin of base/2 per hop: Send waits on the whole chain
// (nodes = len(chain)), a stage on its downstream (nodes =
// len(downstream)), and the tail waits on no one. nodes < 1 counts as 1.
func ChainAckTimeout(base time.Duration, nodes int) time.Duration {
	if nodes < 1 {
		nodes = 1
	}
	return base + time.Duration(nodes-1)*(base/2)
}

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
