package service

import (
	"context"

	"github.com/satyam709/distributed-fs/internal/topology"
)

type NodeInfo interface {
	GetFreeSpace() uint64
	GetNodeID() string
	GetChunkCount() uint32
	GetChunkList() ([]string, error)
	GetGrpcAddr() string
	GetLocation() topology.Location
}

type NodeRegisterer interface {
	RegisterWithMetadata(ctx context.Context) error
	DeregisterFromMetadata(ctx context.Context) error
}

// ChunkDeleter removes stored chunks; store.Store satisfies it. Delete
// fails with ChunkNotFound if the chunk is not stored and with
// ErrCommitInProgress while it is being committed.
type ChunkDeleter interface {
	Delete(id string) error
}
