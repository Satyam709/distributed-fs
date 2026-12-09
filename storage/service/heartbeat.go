package service

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/replication"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// maxDroppedJobReports caps how many dropped repair jobs one beat
	// reports back; metadata's job timeout reclaims the rest.
	maxDroppedJobReports = 32
	// droppedJobReportTimeout bounds each dropped-job report; the beat's
	// work budget may cut it shorter.
	droppedJobReportTimeout = 5 * time.Second
)

// minHeartbeatRPCTimeout is the least time one Heartbeat RPC is given,
// however short the interval.
const minHeartbeatRPCTimeout = 2 * time.Second

// heartbeatRPCTimeout bounds one Heartbeat RPC: one interval, but at least
// minHeartbeatRPCTimeout and at most 10s. The floor decouples the latency
// a node tolerates from how often it beats: with a short interval, a link
// slower than one interval would otherwise fail every beat and get a live
// node marked dead. Beats run one at a time and the ticker drops the ticks
// a slow beat overlaps, so a slow RPC only spaces beats out, and a hung
// one delays the next beat by at most the timeout. With the default 3s
// interval the timeout is the interval, as before.
func heartbeatRPCTimeout(interval time.Duration) time.Duration {
	return min(10*time.Second, max(interval, minHeartbeatRPCTimeout))
}

// HeartbeatConfig sets how often the node heartbeats and how often a
// heartbeat carries a full block report.
type HeartbeatConfig struct {
	Interval           time.Duration
	FullReportInterval time.Duration
}

// HeartbeatSender sends the node's heartbeats, each carrying the chunk
// changes made since the previous one, and acts on the responses: it
// deletes the chunks metadata no longer wants and queues repair jobs.
//
// A heartbeat carries a full block report (every stored chunk id plus the
// time the list was taken) on the first beat, on the first beat after a
// re-registration, when metadata asks for one, and every
// FullReportInterval.
type HeartbeatSender struct {
	cfg        HeartbeatConfig
	client     metaclient.StorageMetadataClientInterface
	nodeInfo   NodeInfo
	replicator replication.Replicator
	registerer NodeRegisterer
	journal    *Journal
	deleter    ChunkDeleter
	logger     *logging.CLogger

	// Owned by the beat loop.
	fullDue  bool
	lastFull time.Time
	// registerPending: the node has not registered since it started, so
	// metadata may hold an old address for it (see RegisterPending).
	registerPending bool

	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
	once   sync.Once
}

// NewHeartbeatSender returns a sender that reports the changes recorded in
// j, which must be the store's change listener, and deletes chunks through
// deleter. registerer may be nil, disabling re-registration.
func NewHeartbeatSender(cfg HeartbeatConfig, client metaclient.StorageMetadataClientInterface, ni NodeInfo, replicator replication.Replicator, registerer NodeRegisterer, j *Journal, deleter ChunkDeleter) *HeartbeatSender {
	return &HeartbeatSender{
		cfg:        cfg,
		client:     client,
		nodeInfo:   ni,
		replicator: replicator,
		registerer: registerer,
		journal:    j,
		deleter:    deleter,
		logger:     logging.NewCLogger().With(slog.String("component", "HeartbeatSender")),
		fullDue:    true,
	}
}

// RegisterPending tells the sender that this node's registration at
// startup failed: every beat, once its heartbeat is sent, tries to
// register again, until one succeeds (see beat). Metadata knows a
// restarted node by its ID, so its heartbeats succeed regardless and never
// prompt a registration (only a NotFound does); without this, a node that
// restarts on a new address while metadata is unreachable keeps its old
// address in metadata, and repairs and reads are sent there. Call it
// before Start.
func (hs *HeartbeatSender) RegisterPending() {
	hs.registerPending = hs.registerer != nil
}

func (hs *HeartbeatSender) Start(ctx context.Context) {
	hs.once.Do(func() {
		hs.ctx, hs.cancel = context.WithCancel(ctx)
		hs.wg.Add(1)
		go func() {
			defer hs.wg.Done()
			hs.run(hs.ctx)
		}()
	})
}

// StopAndWait stops the beat loop and waits for it to exit, or for ctx.
func (hs *HeartbeatSender) StopAndWait(ctx context.Context) {
	hs.once.Do(func() {})
	if hs.cancel == nil {
		return
	}
	hs.cancel()
	done := make(chan struct{})
	go func() {
		hs.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func (hs *HeartbeatSender) run(ctx context.Context) {
	ticker := time.NewTicker(hs.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hs.beat(ctx)
		}
	}
}

// beat sends one heartbeat and acts on its response, then retries a
// pending registration: after, so the registration never delays the
// heartbeat that keeps the node alive.
func (hs *HeartbeatSender) beat(ctx context.Context) {
	defer hs.registerIfPending(ctx)
	req := hs.buildRequest(time.Now())
	reqCtx, cancel := context.WithTimeout(ctx, heartbeatRPCTimeout(hs.cfg.Interval))
	res, err := hs.client.Heartbeat(reqCtx, req)
	cancel()
	if err != nil {
		// Undelivered changes go back to the journal; a full report stays due.
		hs.journal.Restore(req.AddedChunkIds, req.RemovedChunkIds)
		hs.handleSendError(ctx, err)
		return
	}
	hs.logger.Debug("heartbeat sent",
		slog.Int("added", len(req.AddedChunkIds)),
		slog.Int("removed", len(req.RemovedChunkIds)),
		slog.Bool("full", req.FullReport),
	)
	if req.FullReport {
		hs.fullDue = false
		hs.lastFull = time.Now()
	}
	if res.GetRequestFullReport() {
		hs.fullDue = true
	}

	// The work a response asks for is bounded by one Interval, so the next
	// heartbeat is never late enough for metadata to suspect this node.
	// Whatever does not fit is left: metadata re-sends the deletions of
	// deleted files on every beat and the next full report brings back the
	// others; dropped jobs fall to metadata's job timeout.
	workCtx, cancelWork := context.WithTimeout(ctx, hs.cfg.Interval)
	defer cancelWork()
	dropped := hs.enqueueRepairJobs(res.GetRepairJobs())
	hs.executeDeletes(workCtx, res.GetDeleteChunkIds())
	hs.reportDropped(workCtx, dropped)
}

// buildRequest drains the journal into an incremental report and, when one
// is due, adds a full report.
//
// The journal is drained BEFORE the full snapshot is taken, so no change can
// fall between the two. A change recorded after the drain stays in the
// journal for the next beat whether or not the snapshot saw it, and
// metadata applies incremental reports in order: a chunk the snapshot missed
// is re-added by the next beat, and one it listed after its removal is
// removed by the next beat. The report time is taken before the list, so a
// chunk committed on metadata after it is never judged missing.
//
// If the journal overflowed and discarded changes, the full report taken
// after this drain stands in for them.
func (hs *HeartbeatSender) buildRequest(now time.Time) *pb_meta.HeartbeatRequest {
	added, removed, needFull := hs.journal.Drain()
	if needFull {
		hs.fullDue = true
	}
	req := &pb_meta.HeartbeatRequest{
		NodeId:          hs.nodeInfo.GetNodeID(),
		FreeSpace:       int64(hs.nodeInfo.GetFreeSpace()),
		ChunkCount:      int32(hs.nodeInfo.GetChunkCount()),
		AddedChunkIds:   added,
		RemovedChunkIds: removed,
	}
	if !hs.fullDue && now.Sub(hs.lastFull) < hs.cfg.FullReportInterval {
		return req
	}
	reportTime := time.Now()
	all, err := hs.nodeInfo.GetChunkList()
	if err != nil {
		hs.logger.Warn("heartbeat: cannot list chunks, sending incremental report only",
			slog.String("err", err.Error()))
		return req
	}
	req.FullReport = true
	req.AllChunkIds = all
	req.ReportTimeUnixMs = reportTime.UnixMilli()
	return req
}

// registerIfPending retries a pending registration (see RegisterPending),
// bounded by the heartbeat RPC timeout.
func (hs *HeartbeatSender) registerIfPending(ctx context.Context) {
	if !hs.registerPending {
		return
	}
	regCtx, cancel := context.WithTimeout(ctx, heartbeatRPCTimeout(hs.cfg.Interval))
	defer cancel()
	if err := hs.registerer.RegisterWithMetadata(regCtx); err != nil {
		hs.logger.Warn("heartbeat: registration still pending", slog.String("err", err.Error()))
		return
	}
	hs.registerPending = false
}

// handleSendError re-registers the node if metadata does not know it.
func (hs *HeartbeatSender) handleSendError(ctx context.Context, err error) {
	if status.Code(err) != codes.NotFound {
		hs.logger.Warn("heartbeat: send failed", slog.String("err", err.Error()))
		return
	}
	if hs.registerer == nil {
		hs.logger.Warn("heartbeat: node not registered and no registerer to register it")
		return
	}
	hs.logger.Warn("heartbeat: node not registered, registering")
	if err := hs.registerer.RegisterWithMetadata(ctx); err != nil {
		hs.logger.Warn("heartbeat: registration failed", slog.String("err", err.Error()))
		return
	}
	hs.fullDue = true
	hs.registerPending = false
}

// executeDeletes deletes the chunks metadata asked to remove until ctx ends.
// Each removal is reported on a following beat: a successful delete reaches
// the journal through the store's change listener, in order with any
// concurrent re-commit of the same chunk. A chunk that is already gone is
// recorded here. A chunk being committed is left for a later instruction.
//
// It must run on the beat goroutine: ChunkAbsent relies on no Drain running
// between the Delete and the record.
func (hs *HeartbeatSender) executeDeletes(ctx context.Context, ids []string) {
	for i, id := range ids {
		if ctx.Err() != nil {
			hs.logger.Debug("heartbeat: delete budget spent, leaving the remainder",
				slog.Int("left", len(ids)-i))
			return
		}
		switch err := hs.deleter.Delete(id); {
		case err == nil:
			// Reported through the store's change listener.
		case errors.Is(err, dfserrors.ErrChunkNotFound):
			hs.journal.ChunkAbsent(id)
		case errors.Is(err, dfserrors.ErrCommitInProgress):
			hs.logger.Debug("heartbeat: chunk is being committed, delete deferred", slog.String("chunkId", id))
		default:
			hs.logger.Warn("heartbeat: delete failed", slog.String("chunkId", id), slog.String("err", err.Error()))
		}
	}
}

// enqueueRepairJobs queues the repair jobs and returns those the full queue
// dropped.
func (hs *HeartbeatSender) enqueueRepairJobs(jobs []*pb_meta.RepairInstruction) []*pb_meta.RepairInstruction {
	var dropped []*pb_meta.RepairInstruction
	for _, job := range jobs {
		enqueued := hs.replicator.EnqueueRepair(replication.RepairJob{
			JobID:         job.JobId,
			ChunkID:       job.ChunkId,
			Source:        job.SourceAddr,
			Target:        job.TargetAddr,
			TargetNodeID:  job.TargetNodeId,
			DispatchToken: job.DispatchToken,
		})
		if !enqueued {
			dropped = append(dropped, job)
		}
	}
	if len(dropped) > 0 {
		hs.logger.Warn("heartbeat: repair queue full, jobs dropped",
			slog.Int("dropped", len(dropped)), slog.Int("received", len(jobs)))
	}
	return dropped
}

// reportDropped tells metadata about dropped jobs so it can reschedule them
// without waiting for the job timeout. Reports go one at a time, at most
// maxDroppedJobReports of them, each under droppedJobReportTimeout and all
// within ctx, the beat's work budget.
func (hs *HeartbeatSender) reportDropped(ctx context.Context, dropped []*pb_meta.RepairInstruction) {
	for i, job := range dropped {
		if i == maxDroppedJobReports {
			hs.logger.Debug("heartbeat: dropped jobs left to metadata's job timeout",
				slog.Int("count", len(dropped)-i))
			return
		}
		if ctx.Err() != nil {
			return
		}
		reqCtx, cancel := context.WithTimeout(ctx, droppedJobReportTimeout)
		_, err := hs.client.ReportRepairResult(reqCtx, &pb_meta.ReportRepairResultRequest{
			JobId:         job.JobId,
			JobSucceed:    false,
			Error:         "job dropped: job queue is full",
			NodeId:        hs.nodeInfo.GetNodeID(),
			TargetNodeId:  job.TargetNodeId,
			DispatchToken: job.DispatchToken,
		})
		cancel()
		if err != nil {
			hs.logger.Warn("heartbeat: dropped job report failed",
				slog.String("jobId", job.JobId), slog.String("err", err.Error()))
		}
	}
}
