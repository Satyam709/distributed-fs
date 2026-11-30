// Package server wires up the gRPC transport for the storage node.
// Service implementations live in storage_handler.go (StorageService) and
// replication_handler.go (ReplicationService).
package server

import (
	"errors"

	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// chunkWriteStatus converts a ChunkWriter Write/Finalize failure into a gRPC
// status. Conditions the caller can act on keep a specific code and their
// cause; anything else is reported as Internal with msg only.
func chunkWriteStatus(err error, msg string) error {
	var code codes.Code
	switch {
	case errors.Is(err, dfserrors.ErrChunkExists):
		code = codes.AlreadyExists
	case errors.Is(err, dfserrors.ErrCommitInProgress):
		code = codes.Aborted
	case errors.Is(err, dfserrors.ErrInsufficientSpace):
		code = codes.ResourceExhausted
	case errors.Is(err, dfserrors.ErrChunkTooLarge):
		code = codes.InvalidArgument
	default:
		return status.Error(codes.Internal, msg)
	}
	return status.Errorf(code, "%s: %v", msg, err)
}
