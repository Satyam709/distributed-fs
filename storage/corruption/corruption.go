// Package corruption takes corrupt chunk replicas out of service. Every path
// that reads a stored chunk (serving a read, copying it to a peer) hands a
// verification failure to a Handler, so a corrupt replica is quarantined
// and reported the same way whoever finds it.
package corruption

import (
	"context"
	"errors"
	"log/slog"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	"google.golang.org/grpc"
)

// reportTimeout bounds the background ReportCorruption call.
const reportTimeout = 5 * time.Second

// Quarantiner takes a chunk out of service; store.Store satisfies it.
type Quarantiner interface {
	Quarantine(chunkId string) error
}

// Reporter tells the metadata service about a corrupt replica.
type Reporter interface {
	ReportCorruption(ctx context.Context, in *pb_meta.ReportCorruptionRequest, opts ...grpc.CallOption) (*pb_meta.ReportCorruptionResponse, error)
}

// Handler quarantines corrupt replicas and reports them. It is safe for
// concurrent use.
type Handler struct {
	store    Quarantiner
	reporter Reporter // nil: corruption is quarantined but not reported
	nodeID   string
	logger   *logging.CLogger
}

// NewHandler returns a Handler that quarantines in s and reports to r as
// nodeID. A nil logger selects a default one.
func NewHandler(s Quarantiner, r Reporter, nodeID string, logger *logging.CLogger) *Handler {
	if logger == nil {
		logger = logging.NewCLogger()
	}
	return &Handler{store: s, reporter: r, nodeID: nodeID, logger: logger}
}

// Handle takes chunkId out of service after reading it failed verification
// with cause. The chunk is quarantined before Handle returns, so no later
// read or copy uses it, and reported to the metadata service in the
// background, so the replica is evicted and re-replicated from a healthy
// copy. The report keeps ctx's values but not its cancellation: it must
// outlive the request that found the corruption.
func (h *Handler) Handle(ctx context.Context, chunkId string, cause error) {
	h.logger.Error("corrupt replica detected", cause, slog.String("chunkId", chunkId))
	if err := h.store.Quarantine(chunkId); err != nil && !errors.Is(err, dfserrors.ErrChunkNotFound) {
		h.logger.Error("quarantine failed", err, slog.String("chunkId", chunkId))
	}
	if h.reporter != nil {
		go h.report(context.WithoutCancel(ctx), chunkId)
	}
}

// report tells the metadata service this node's replica of chunkId is
// corrupt.
func (h *Handler) report(ctx context.Context, chunkId string) {
	ctx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()
	_, err := h.reporter.ReportCorruption(ctx, &pb_meta.ReportCorruptionRequest{
		ChunkId:    chunkId,
		ReporterId: h.nodeID,
	})
	if err != nil {
		h.logger.Error("corruption report failed", err, slog.String("chunkId", chunkId))
		return
	}
	h.logger.Info("corruption reported", slog.String("chunkId", chunkId))
}
