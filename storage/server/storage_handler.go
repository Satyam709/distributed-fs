package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/chunk"
	"github.com/satyam709/distributed-fs/storage/corruption"
	"github.com/satyam709/distributed-fs/storage/pipeline"
	"github.com/satyam709/distributed-fs/storage/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MetadataClient is the subset of the metadata service the storage handler
// calls: reporting corrupt replicas found while serving reads. Chunk commits
// are the writer's job (see WriteChunk), never the storage node's.
type MetadataClient interface {
	ReportCorruption(ctx context.Context, in *pb_meta.ReportCorruptionRequest, opts ...grpc.CallOption) (*pb_meta.ReportCorruptionResponse, error)
}

// StorageServerHandler implements the StorageServiceServer gRPC interface.
type StorageServerHandler struct {
	pb_storage.UnimplementedStorageServiceServer
	Store store.Store
	// Stage serves WriteChunk, the pipelined chain-replication write path.
	Stage      *pipeline.Stage
	MetaClient MetadataClient
	NodeID     string
	corruption *corruption.Handler // takes corrupt replicas found by reads out of service
	logger     *logging.CLogger
}

// NewStorageServerHandler creates a StorageServer with a component-scoped logger.
// Returns an error if s or stage is nil.
func NewStorageServerHandler(s store.Store, logger *logging.CLogger, metaClient MetadataClient, nodeID string, stage *pipeline.Stage) (*StorageServerHandler, error) {
	if s == nil {
		return nil, errors.New("StorageServer: Store must not be nil")
	}
	if stage == nil {
		return nil, errors.New("StorageServer: Stage must not be nil")
	}
	l := logging.NewCLogger()
	if logger != nil {
		l = logger
	}
	l = l.With(slog.String("component", "StorageServer"))
	return &StorageServerHandler{
		Store:      s,
		Stage:      stage,
		MetaClient: metaClient,
		NodeID:     nodeID,
		corruption: corruption.NewHandler(s, metaClient, nodeID, l),
		logger:     l,
	}, nil
}

// WriteChunk writes one chunk through a chain of nodes; see pipeline.Stage.
func (s *StorageServerHandler) WriteChunk(stream grpc.BidiStreamingServer[pb_storage.WritePacket, pb_storage.WriteAck]) error {
	return s.Stage.Serve(stream)
}

// GetChunk reads the requested chunk from the store and streams it to the
// client in frames aligned to the chunk's CRC blocks. Every block is verified
// against its CRC32C before it is sent, and each frame carries its own
// SHA-256 checksum so the client can detect corruption during transit.
//
// A block that fails verification ends the stream with DataLoss; the replica
// is quarantined and reported to the metadata service, which re-replicates
// the chunk from a healthy copy.
//
// Error codes:
//   - InvalidArgument — empty chunk_id
//   - NotFound        — chunk does not exist in the store
//   - DataLoss        — the stored chunk is corrupt
//   - Internal        — I/O error while reading / streaming
func (s *StorageServerHandler) GetChunk(req *pb_storage.GetChunkRequest, stream grpc.ServerStreamingServer[pb_storage.GetChunkResponse]) error {
	chunkId := req.GetChunkId()
	s.logger.Info("GetChunk: called", slog.String("chunkId", chunkId))

	if chunkId == "" {
		s.logger.Error("GetChunk: empty chunk_id", dfserrors.ErrInvalidChunkId)
		return status.Error(codes.InvalidArgument, "chunk_id must not be empty")
	}

	if !s.Store.Exists(chunkId) {
		s.logger.Error("GetChunk: chunk not found", dfserrors.ErrChunkNotFound,
			slog.String("chunkId", chunkId))
		return status.Error(codes.NotFound, "chunk not found")
	}

	var corrupt chunk.ErrCorruptBlock
	reader, err := chunk.NewChunkReader(chunkId, s.Store, 0 /* default frame size */)
	if err != nil {
		if errors.Is(err, chunk.ErrChunkNotFound) {
			return status.Error(codes.NotFound, "chunk not found")
		}
		if errors.As(err, &corrupt) {
			return s.handleCorruptChunk(stream.Context(), chunkId, corrupt)
		}
		s.logger.Error("GetChunk: failed to create reader", err,
			slog.String("chunkId", chunkId))
		return status.Error(codes.Internal, "failed to open chunk for reading")
	}
	defer reader.Close()

	s.logger.Info("GetChunk: streaming chunk", slog.String("chunkId", chunkId))

	for {
		frame, nextErr := reader.Next()
		if nextErr == io.EOF {
			// All frames delivered; stream is complete.
			break
		}
		if errors.As(nextErr, &corrupt) {
			return s.handleCorruptChunk(stream.Context(), chunkId, corrupt)
		}
		if nextErr != nil {
			s.logger.Error("GetChunk: reader.Next failed", nextErr,
				slog.String("chunkId", chunkId))
			return status.Error(codes.Internal, "error reading chunk data")
		}

		resp := &pb_storage.GetChunkResponse{
			ChunkId:  chunkId,
			Data:     frame.Data,
			Checksum: frame.Checksum,
			IsLast:   frame.IsLast,
		}

		if sendErr := stream.Send(resp); sendErr != nil {
			s.logger.Error("GetChunk: stream send failed", sendErr,
				slog.String("chunkId", chunkId))
			return status.Error(codes.Internal, "failed to send chunk frame")
		}

		if frame.IsLast {
			break
		}
	}

	s.logger.Info("GetChunk: done", slog.String("chunkId", chunkId))
	return nil
}

// handleCorruptChunk takes a replica that failed read verification out of
// service (see corruption.Handler.Handle) and returns the DataLoss status
// for the read.
func (s *StorageServerHandler) handleCorruptChunk(ctx context.Context, chunkId string, cause chunk.ErrCorruptBlock) error {
	s.corruption.Handle(ctx, chunkId, cause)
	return status.Errorf(codes.DataLoss, "chunk %s is corrupt: %v", chunkId, cause)
}

// DeleteChunk removes a chunk from the store. The operation is idempotent:
// deleting a non-existent chunk is treated as success (Success=true).
//
// Error codes:
//   - InvalidArgument — empty chunk_id
//   - Aborted         — the chunk is being committed; retry later
//   - Internal        — unexpected I/O error during deletion
func (s *StorageServerHandler) DeleteChunk(req *pb_storage.DeleteChunkRequest, stream grpc.ServerStreamingServer[pb_storage.DeleteChunkResponse]) error {
	chunkId := req.GetChunkId()
	s.logger.Info("DeleteChunk: called", slog.String("chunkId", chunkId))

	if chunkId == "" {
		s.logger.Error("DeleteChunk: empty chunk_id", dfserrors.ErrInvalidChunkId)
		return status.Error(codes.InvalidArgument, "chunk_id must not be empty")
	}

	err := s.Store.Delete(chunkId)
	if errors.Is(err, dfserrors.ErrCommitInProgress) {
		return status.Errorf(codes.Aborted, "delete chunk: %v", err)
	}
	if err != nil && !errors.Is(err, dfserrors.ErrChunkNotFound) {
		s.logger.Error("DeleteChunk: delete failed", err,
			slog.String("chunkId", chunkId))
		return status.Error(codes.Internal, "failed to delete chunk")
	}

	// Idempotent — ErrChunkNotFound is treated as success.
	s.logger.Info("DeleteChunk: success", slog.String("chunkId", chunkId))
	return stream.Send(&pb_storage.DeleteChunkResponse{
		Response: &pb_storage.Response{
			Code: 200,
			Msg:  "Chunk Deleted",
		},
		Success: true,
	})
}

// VerifyChunk checks the integrity of the named chunk.
//
// Behaviour:
//   - The server always runs an internal verify (recompute SHA-256 vs stored
//     checksum index). A mismatch yields IsValid=false.
//   - If req.Checksum is additionally non-empty, the recomputed SHA-256 is
//     also compared against the caller-supplied value. A mismatch yields
//     IsValid=false but is NOT returned as an RPC error — corruption is a
//     data-level result, not a protocol error.
//   - NotFound is returned only if the chunk does not exist at all.
//
// Error codes:
//   - InvalidArgument — empty chunk_id
//   - NotFound        — chunk does not exist
//   - Internal        — unexpected I/O error
func (s *StorageServerHandler) VerifyChunk(ctx context.Context, req *pb_storage.VerifyChunkRequest) (*pb_storage.VerifyChunkResponse, error) {
	chunkId := req.GetChunkId()
	s.logger.Info("VerifyChunk: called", slog.String("chunkId", chunkId))

	if chunkId == "" {
		s.logger.Error("VerifyChunk: empty chunk_id", dfserrors.ErrInvalidChunkId)
		return nil, status.Error(codes.InvalidArgument, "chunk_id must not be empty")
	}

	if !s.Store.Exists(chunkId) {
		s.logger.Error("VerifyChunk: chunk not found", dfserrors.ErrChunkNotFound,
			slog.String("chunkId", chunkId))
		return nil, status.Error(codes.NotFound, "chunk not found")
	}

	// Internal consistency check: recompute SHA-256 and compare to the stored
	// checksum index.
	computed, verifyErr := s.Store.Verify(chunkId)
	if verifyErr != nil {
		if errors.Is(verifyErr, dfserrors.ErrVerifyFailed) {
			s.logger.Info("VerifyChunk: internal checksum mismatch — chunk corrupted",
				slog.String("chunkId", chunkId))
			return &pb_storage.VerifyChunkResponse{
				Response: &pb_storage.Response{Code: 200, Msg: "verification complete"},
				IsValid:  false,
			}, nil
		}
		s.logger.Error("VerifyChunk: store.Verify failed", verifyErr,
			slog.String("chunkId", chunkId))
		return nil, status.Error(codes.Internal, "verification failed")
	}

	// Caller-supplied checksum comparison (optional).
	if len(req.Checksum) > 0 {
		if !bytes.Equal(computed, req.Checksum) {
			s.logger.Info("VerifyChunk: caller-supplied checksum mismatch",
				slog.String("chunkId", chunkId))
			return &pb_storage.VerifyChunkResponse{
				Response: &pb_storage.Response{Code: 200, Msg: "verification complete"},
				IsValid:  false,
			}, nil
		}
	}

	s.logger.Info("VerifyChunk: valid", slog.String("chunkId", chunkId))
	return &pb_storage.VerifyChunkResponse{
		Response: &pb_storage.Response{Code: 200, Msg: "verification complete"},
		IsValid:  true,
	}, nil
}
