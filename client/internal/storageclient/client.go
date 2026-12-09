// Package storageclient provides an interface for interacting with storage
// nodes. Business logic depends on the Client interface, not on gRPC stubs.
package storageclient

import (
	"context"

	"github.com/satyam709/distributed-fs/internal/pipeline"
)

// Client defines storage node operations.
// Node addresses are passed per call; the implementation pools connections.
type Client interface {
	// WriteChunk writes one chunk through chain over the WriteChunk
	// pipeline. The error is non-nil only when ctx is done or the write
	// cannot start locally (such as an invalid chain); every remote failure
	// is reported in the Result.
	WriteChunk(ctx context.Context, chain []pipeline.Node, h pipeline.Header, data []byte) (pipeline.Result, error)

	// GetChunk downloads a chunk from a storage node. The implementation
	// handles stream frame assembly.
	GetChunk(ctx context.Context, addr string, chunkID string) ([]byte, error)

	// Close cleans up all pooled connections.
	Close() error
}
