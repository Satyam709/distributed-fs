package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/chunk"
	"github.com/satyam709/distributed-fs/storage/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Replicator is the interface that ReplicationManager satisfies.
// StorageServer calls it after a successful chunk finalise.
type Replicator interface {
	ReplicatorToNodes(ctx context.Context, chunkId string, targets []string, async bool) ([]string, error)
}

// MetadataClient is the subset of the metadata service the storage handler
// calls: committing chunks after storage and replication, and reporting
// corrupt replicas found while serving reads.
type MetadataClient interface {
	CommitChunk(ctx context.Context, in *pb_meta.CommitChunkRequest, opts ...grpc.CallOption) (*pb_meta.CommitChunkResponse, error)
	ReportCorruption(ctx context.Context, in *pb_meta.ReportCorruptionRequest, opts ...grpc.CallOption) (*pb_meta.ReportCorruptionResponse, error)
}

// corruptionReportTimeout bounds the asynchronous ReportCorruption call made
// after a read finds a corrupt block.
const corruptionReportTimeout = 5 * time.Second

// StorageServerHandler implements the StorageServiceServer gRPC interface.
type StorageServerHandler struct {
	pb_storage.UnimplementedStorageServiceServer
	Store      store.Store
	Replicator Replicator
	MetaClient MetadataClient
	NodeID     string
	logger     *logging.CLogger
}

// NewStorageServerHandler creates a StorageServer with a component-scoped logger.
// Returns an error if s is nil.
func NewStorageServerHandler(s store.Store, logger *logging.CLogger, metaClient MetadataClient, nodeID string, r ...Replicator) (*StorageServerHandler, error) {
	if s == nil {
		return nil, errors.New("StorageServer: Store must not be nil")
	}
	l := logging.NewCLogger()
	if logger != nil {
		l = logger
	}
	l = l.With(slog.String("component", "StorageServer"))
	var repl Replicator
	if len(r) > 0 {
		repl = r[0]
	}
	return &StorageServerHandler{Store: s, Replicator: repl, MetaClient: metaClient, NodeID: nodeID, logger: l}, nil
}

// PutChunk receives a client-streaming RPC that delivers chunk data in
// sequential frames and atomically commits the chunk once all frames have
// been received and the final checksum is verified.
//
// Protocol:
//   - Each request frame carries chunk_id, a data payload, a cumulative
//     SHA-256 checksum, and an is_last flag.
//   - The checksum on each frame covers all bytes received so far (cumulative),
//     so the final frame's checksum is the SHA-256 of the entire chunk.
//   - All frames in a single stream must share the same chunk_id.
//   - The server creates a ChunkWriter on the first frame, writes each frame
//     to a temporary file, then on EOF atomically renames it to the final
//     chunk path after verifying the cumulative checksum.
//
// Re-uploading a chunk the node already holds with identical content
// succeeds (commits are idempotent), so a client may safely retry.
//
// Error codes:
//   - InvalidArgument   — empty stream, stream closed before is_last,
//     chunk_id mismatch across frames, or chunk larger than MaxChunkBytes.
//   - AlreadyExists     — chunk_id is already stored with different content.
//   - Aborted           — another upload of the same chunk is committing.
//   - ResourceExhausted — the node's capacity limit would be exceeded.
//   - Internal          — writer initialisation, frame write, or finalize failure.
func (s *StorageServerHandler) PutChunk(stream grpc.ClientStreamingServer[pb_storage.PutChunkRequest, pb_storage.PutChunkResponse]) error {
	var writer *chunk.ChunkWriter
	var registeredChunkId string
	var fileId string        // owning file, taken from the first frame
	var replicateTo []string // addresses extracted from the first frame

	s.logger.Info("PutChunk: stream opened")
	var lastFrame *pb_storage.PutChunkRequest

	for {
		frame, err := stream.Recv()
		// EOF: client closed the send side.
		if err == io.EOF {
			// No frames were received at all — malformed call.
			if writer == nil {
				s.logger.Error("PutChunk: EOF before any frame received", dfserrors.ErrInvalidChunkId)
				return status.Error(codes.InvalidArgument, "no data received")
			}

			// Stream closed before the client set is_last — treat as broken.
			if lastFrame == nil || !lastFrame.IsLast {
				s.logger.Error("PutChunk: stream closed without is_last flag", dfserrors.ErrInvalidChunkId)
				writer.Abort()
				return status.Error(codes.InvalidArgument, "stream closed before final frame")
			}

			// Finalize: verify cumulative checksum and atomically commit.
			// lastFrame.Checksum is the SHA-256 of the entire chunk content
			// accumulated across all frames.  ChunkWriter compares it against
			// its own running hash and renames the .tmp file to .chunk on match.
			s.logger.Info("PutChunk: finalising chunk", slog.String("chunkId", lastFrame.ChunkId))

			if finalizeErr := writer.Finalize(lastFrame.Checksum); finalizeErr != nil {
				s.logger.Error("PutChunk: finalize failed", finalizeErr,
					slog.String("chunkId", lastFrame.ChunkId))
				return chunkWriteStatus(finalizeErr, "failed to finalize chunk")
			}

			s.logger.Info("PutChunk: chunk stored", slog.String("chunkId", lastFrame.ChunkId))

			confirmedNodes := []string{s.NodeID}

			if s.Replicator != nil && len(replicateTo) > 0 {
				s.logger.Info("PutChunk: triggering replication",
					slog.String("chunkId", lastFrame.ChunkId),
					slog.Int("targets", len(replicateTo)),
				)
				successfulReplicas, replErr := s.Replicator.ReplicatorToNodes(
					stream.Context(), lastFrame.ChunkId, replicateTo, false,
				)
				if replErr != nil {
					s.logger.Info("PutChunk: replication failed (partial)",
						slog.String("chunkId", lastFrame.ChunkId),
						slog.String("error", replErr.Error()),
					)
				}
				confirmedNodes = append(confirmedNodes, successfulReplicas...)
			}

			if s.MetaClient != nil {
				ctx, cancel := context.WithTimeout(stream.Context(), 10*time.Second)
				defer cancel()
				_, err := s.MetaClient.CommitChunk(ctx, &pb_meta.CommitChunkRequest{
					ChunkId:        lastFrame.ChunkId,
					FileId:         fileId,
					ConfirmedNodes: confirmedNodes,
					Checksum:       []byte(lastFrame.Checksum),
					Size:           writer.Written(),
				})
				if err != nil {
					s.logger.Error("PutChunk: failed to commit chunk to metadata", err,
						slog.String("chunkId", lastFrame.ChunkId))
					return status.Errorf(codes.Internal, "metadata commit failed: %v", err)
				}
				s.logger.Info("PutChunk: chunk committed to metadata",
					slog.String("chunkId", lastFrame.ChunkId),
					slog.Int("confirmedNodes", len(confirmedNodes)))
			}

			// Echo the chunk_id and the client-supplied checksum back so the
			// caller can confirm the correct chunk was committed.
			return stream.SendAndClose(&pb_storage.PutChunkResponse{
				Response: &pb_storage.Response{
					Code: 200,
					Msg:  "Chunk Stored",
				},
				ChunkId:  lastFrame.ChunkId,
				Checksum: lastFrame.Checksum,
			})
		}

		// Transport error.
		if err != nil {
			s.logger.Error("PutChunk: stream recv error", err)
			if writer != nil {
				writer.Abort() // delete the partial .tmp file
			}
			return status.Error(codes.Internal, "stream error")
		}

		// First frame: open a ChunkWriter for this chunk.
		// ChunkWriter creates the .tmp file and begins accumulating the
		// running SHA-256 hash that will be compared against the final checksum.
		if writer == nil {
			s.logger.Debug("PutChunk: first frame, opening writer",
				slog.String("chunkId", frame.ChunkId))

			writer, err = chunk.NewChunkWriter(frame.ChunkId, s.Store)
			if err != nil {
				s.logger.Error("PutChunk: failed to open writer", err,
					slog.String("chunkId", frame.ChunkId))
				return status.Error(codes.Internal, "failed to initialise chunk writer")
			}
			registeredChunkId = frame.ChunkId
			fileId = frame.FileId

			// Capture replica targets from the first frame's replicate_to field.
			for _, ni := range frame.ReplicateTo {
				if ni != nil && ni.GetAddress() != "" {
					replicateTo = append(replicateTo, ni.GetAddress())
				}
			}
			slog.Info("got targets ", "len", len(replicateTo))
		}

		// Reject frames that switch chunk_id mid-stream.
		// All frames in a stream must target the same chunk.  A mismatch
		// indicates a client bug or a multiplexed stream that we do not support.
		if registeredChunkId != frame.ChunkId {
			s.logger.Error("PutChunk: chunk_id changed mid-stream", dfserrors.ErrInvalidChunkId,
				slog.String("registered", registeredChunkId),
				slog.String("received", frame.ChunkId),
			)
			writer.Abort()
			return status.Error(codes.InvalidArgument, "chunk-id mismatch across frames")
		}

		// Write frame payload.
		s.logger.Debug("PutChunk: writing frame",
			slog.String("chunkId", frame.ChunkId),
			slog.Int("frameBytes", len(frame.Data)),
		)

		if writeErr := writer.Write(frame.Data); writeErr != nil {
			s.logger.Error("PutChunk: frame write failed", writeErr,
				slog.String("chunkId", frame.ChunkId))
			writer.Abort()
			return chunkWriteStatus(writeErr, "failed to write chunk frame")
		}

		lastFrame = frame
	}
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
// service and returns the DataLoss status for the read. The chunk is
// quarantined before returning, so no later read is served from it, and
// reported to the metadata service in the background.
func (s *StorageServerHandler) handleCorruptChunk(ctx context.Context, chunkId string, cause chunk.ErrCorruptBlock) error {
	s.logger.Error("GetChunk: corrupt replica detected", cause,
		slog.String("chunkId", chunkId),
		slog.Int("block", cause.Index),
	)
	if err := s.Store.Quarantine(chunkId); err != nil && !errors.Is(err, dfserrors.ErrChunkNotFound) {
		s.logger.Error("GetChunk: quarantine failed", err, slog.String("chunkId", chunkId))
	}
	if s.MetaClient != nil {
		// The report must outlive this RPC, so it keeps ctx's values but not
		// its cancellation.
		go s.reportCorruption(context.WithoutCancel(ctx), chunkId)
	}
	return status.Errorf(codes.DataLoss, "chunk %s is corrupt: %v", chunkId, cause)
}

// reportCorruption tells the metadata service this node's replica of chunkId
// is corrupt, so it is evicted and re-replicated from a healthy copy.
func (s *StorageServerHandler) reportCorruption(ctx context.Context, chunkId string) {
	ctx, cancel := context.WithTimeout(ctx, corruptionReportTimeout)
	defer cancel()
	_, err := s.MetaClient.ReportCorruption(ctx, &pb_meta.ReportCorruptionRequest{
		ChunkId:    chunkId,
		ReporterId: s.NodeID,
	})
	if err != nil {
		s.logger.Error("GetChunk: corruption report failed", err, slog.String("chunkId", chunkId))
		return
	}
	s.logger.Info("GetChunk: corruption reported", slog.String("chunkId", chunkId))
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
