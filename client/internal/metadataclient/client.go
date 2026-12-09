// Package metadataclient provides an interface for interacting with the
// metadata service. Business logic depends on the Client interface, not
// on gRPC stubs directly — enabling mock-based testing and easy backend swap.
package metadataclient

import (
	"context"

	"github.com/satyam709/distributed-fs/internal/pipeline"
)

// Node is a storage node of a write pipeline. It is an alias so placements
// feed the pipeline without conversion.
type Node = pipeline.Node

// Placement is where a chunk should be written: its write pipeline, the
// primary first.
type Placement struct {
	ChunkID  string
	Pipeline []Node
}

// CreateFileResult is the outcome of CreateFile.
type CreateFileResult struct {
	FileID     string
	Placements []Placement
	// MinWriteReplicas is the write quorum W: a chunk commit needs at least
	// this many confirmed nodes.
	MinWriteReplicas int
	// ReplicationFactor is the number of replicas each chunk should have.
	ReplicationFactor int
}

// FileInfo represents file metadata returned by the metadata service.
type FileInfo struct {
	FileID    string
	FileName  string
	FileSize  int64
	ChunkSize int64
	ChunkIDs  []string
	Status    string
	CreatedAt int64
}

// ChunkInfo represents chunk metadata with replica location addresses.
type ChunkInfo struct {
	ChunkID    string
	FileID     string
	ChunkIndex int
	Size       int64
	Checksum   []byte
	Replicas   []string // node addresses that hold this chunk
}

// Client defines the metadata operations the DFS client needs.
// Implementations include a gRPC client (for production) and an in-memory
// mock (for testing).
type Client interface {
	// CreateFile registers a new file and obtains chunk placement assignments.
	// A placement may hold fewer than ReplicationFactor nodes, but never
	// fewer than MinWriteReplicas.
	CreateFile(ctx context.Context, fileID, fileName string, fileSize int64, chunkSize int64, chunkIDs []string) (CreateFileResult, error)

	// CommitChunk records that the nodes in nodeIDs stored the chunk with
	// content sha and size bytes. Fewer than MinWriteReplicas nodes fail with
	// ResourceExhausted; NotFound means the upload is gone. Re-committing a
	// committed chunk with the same content succeeds.
	CommitChunk(ctx context.Context, chunkID, fileID string, nodeIDs []string, sha []byte, size int64) error

	// ReplacePipelineNode picks up to count live nodes (the replication
	// factor when count <= 0) for a chunk of a file being uploaded, other
	// than the nodes in exclude. ResourceExhausted means no node is
	// available; NotFound means the upload is gone.
	ReplacePipelineNode(ctx context.Context, chunkID, fileID string, exclude []string, count int) (nodes []Node, minWrite, rf int, err error)

	// GetFile retrieves the metadata for a file including all its chunks
	// and current replica locations.
	GetFile(ctx context.Context, fileID string) (*FileInfo, []ChunkInfo, error)

	// GetFileByName retrieves file metadata by filename. This is a
	// convenience that the CLI uses (users reference files by name).
	GetFileByName(ctx context.Context, fileName string) (*FileInfo, []ChunkInfo, error)

	// ListFiles returns all files, optionally filtered by a name prefix.
	ListFiles(ctx context.Context, prefix string) ([]FileInfo, error)

	// DeleteFile marks a file as deleted in the metadata.
	DeleteFile(ctx context.Context, fileID string) error

	// CommitFile finalises a file upload by transitioning its status from
	// "creating" to "complete" after validating all chunks are committed.
	CommitFile(ctx context.Context, fileID string, fileSize int64, checksum []byte) error

	// GetChunkLocations returns the live node addresses for a chunk.
	GetChunkLocations(ctx context.Context, chunkID string) ([]string, error)

	// Close cleans up any resources held by the client (e.g. gRPC connections).
	Close() error
}
