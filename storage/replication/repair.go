// Package replication — ReplicationManager: the repair worker pool.
package replication

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/storage/chunk"
	"github.com/satyam709/distributed-fs/storage/corruption"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxConcurrentStreams = 8   // semaphore capacity — prevents disk/network saturation
	repairQueueCap       = 256 // buffered repair job channel
	numRepairWorkers     = 4
	repairReportTimeout  = 10 * time.Second // bounds one repair result report
	// repairReportWindow bounds how long a repair result report is retried
	// (see report); the scheduler's job timeout is the net beyond it.
	repairReportWindow = time.Minute
	// repairReportBackoff is the first wait between report attempts; it
	// doubles up to repairReportMaxBackoff.
	repairReportBackoff    = 200 * time.Millisecond
	repairReportMaxBackoff = 5 * time.Second
)

// RepairJob is a single repair instruction piggybacked on a heartbeat response.
type RepairJob struct {
	JobID   string
	ChunkID string
	Source  string // address of source node (self, normally)
	Target  string // address of replica to repair
	// TargetNodeID and DispatchToken identify the dispatch; the result
	// report echoes them so metadata never credits it to another dispatch.
	TargetNodeID  string
	DispatchToken uint64
}

type Replicator interface {
	EnqueueRepair(job RepairJob) bool
}

// ReplicationManager drains a background repair queue populated by metadata
// heartbeat responses, copying each chunk to its target over WriteChunk.
type ReplicationManager struct {
	dialer     *PeerDialer
	store      store.Store
	policy     RetryPolicy
	nodeID     string // this storage node's ID, used when reporting repair results
	metaclient metaclient.StorageMetadataClientInterface
	corruption *corruption.Handler // takes corrupt local copies out of service
	sem        chan struct{}       // limits concurrent outbound streams
	repairQ    chan RepairJob
	logger     *logging.CLogger

	inflight   map[string]struct{} // key: "chunkID:target" — dedup in-flight repairs
	inflightMu sync.Mutex

	// reportWindow and reportBackoff time the retries of a repair result
	// report; NewReplicationManager sets them to repairReportWindow and
	// repairReportBackoff.
	reportWindow, reportBackoff time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewReplicationManager creates a manager. Call Start() to launch repair workers.
func NewReplicationManager(dialer *PeerDialer, s store.Store, client metaclient.StorageMetadataClientInterface, nodeID string) *ReplicationManager {
	ctx, cancel := context.WithCancel(context.Background())
	logger := logging.NewCLogger().With(slog.String("component", "ReplicationManager"))
	return &ReplicationManager{
		dialer:     dialer,
		store:      s,
		policy:     DefaultRetryPolicy(),
		nodeID:     nodeID,
		sem:        make(chan struct{}, maxConcurrentStreams),
		repairQ:    make(chan RepairJob, repairQueueCap),
		metaclient: client,
		corruption: corruption.NewHandler(s, client, nodeID, logger),
		inflight:   make(map[string]struct{}),
		logger:     logger,

		reportWindow:  repairReportWindow,
		reportBackoff: repairReportBackoff,
		ctx:           ctx,
		cancel:        cancel,
	}
}

// Start launches the repair worker pool. Safe to call once.
func (m *ReplicationManager) Start() {
	for i := range numRepairWorkers {
		m.wg.Add(1)
		go m.worker(i)
	}
	m.logger.Info("ReplicationManager: started", slog.Int("workers", numRepairWorkers))
}

// Stop signals workers to stop and waits for them to drain.
func (m *ReplicationManager) Stop() {
	m.logger.Info("ReplicationManager: stopping")
	m.cancel()
	m.wg.Wait()
	m.logger.Info("ReplicationManager: stopped")
}

// EnqueueRepair queues a repair job non-blocking. Duplicates (same chunkID+target)
// are silently dropped to prevent repair floods from repeated heartbeat deliveries.
// Returns true if the job was accepted, false if the queue is full.
func (m *ReplicationManager) EnqueueRepair(job RepairJob) bool {
	key := job.ChunkID + ":" + job.Target
	m.inflightMu.Lock()
	if _, exists := m.inflight[key]; exists {
		m.inflightMu.Unlock()
		m.logger.Debug("ReplicationManager: dedup repair job (already in-flight)",
			slog.String("chunkId", job.ChunkID),
			slog.String("target", job.Target),
		)
		return true
	}
	m.inflight[key] = struct{}{}
	m.inflightMu.Unlock()

	select {
	case m.repairQ <- job:
		m.logger.Debug("ReplicationManager: repair enqueued",
			slog.String("chunkId", job.ChunkID),
			slog.String("target", job.Target),
		)
		return true
	default:
		m.inflightMu.Lock()
		delete(m.inflight, key)
		m.inflightMu.Unlock()
		m.logger.Debug("ReplicationManager: repair queue full, dropping job",
			slog.String("chunkId", job.ChunkID))
		return false
	}
}

// copyChunk copies job's chunk to its target as a one-node WriteChunk
// pipeline. It succeeds only when the target confirms the chunk's recorded
// SHA-256. A source that fails verification is quarantined (see readError).
func (m *ReplicationManager) copyChunk(ctx context.Context, job RepairJob) error {
	select {
	case m.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-m.sem }()

	reader, err := chunk.NewChunkReader(job.ChunkID, m.store, frameSize)
	if err != nil {
		return m.readError(ctx, job.ChunkID, fmt.Errorf("open ChunkReader for %q: %w", job.ChunkID, err))
	}
	defer reader.Close()
	meta, err := m.store.Meta(job.ChunkID)
	if err != nil {
		return fmt.Errorf("read meta of %q: %w", job.ChunkID, err)
	}

	conn, err := m.dialer.Get(job.Target)
	if err != nil {
		return fmt.Errorf("dial %q: %w", job.Target, err)
	}
	chain := []pipeline.Node{{ID: job.TargetNodeID, Addr: job.Target}}
	header := pipeline.Header{
		ChunkID:    job.ChunkID,
		Generation: uint64(time.Now().UnixNano()),
		Size:       meta.Size,
		SHA256:     meta.SHA256,
	}
	res, err := pipeline.Send(ctx, pb_storage.NewStorageServiceClient(conn), chain, header, newChunkSource(reader), pipeline.Options{})
	if err != nil {
		return m.readError(ctx, job.ChunkID, fmt.Errorf("copy %q to %q: %w", job.ChunkID, job.Target, err))
	}
	if len(res.Confirmed(meta.SHA256)) == 1 {
		m.logger.Info("copyChunk: success",
			slog.String("chunkId", job.ChunkID),
			slog.String("target", job.Target),
		)
		return nil
	}
	if err := res.Err(); err != nil {
		return err
	}
	// Err is nil yet the recorded SHA-256 is unconfirmed: the target
	// committed other content.
	return fmt.Errorf("target %q did not confirm the SHA-256 of %q", job.Target, job.ChunkID)
}

// readError returns err, a failure to read the local copy of chunkId. A
// copy that failed verification is first taken out of service, so it is
// never sent to a peer or picked as a repair source again.
func (m *ReplicationManager) readError(ctx context.Context, chunkId string, err error) error {
	var corrupt chunk.ErrCorruptBlock
	if errors.As(err, &corrupt) {
		m.corruption.Handle(ctx, chunkId, corrupt)
	}
	return err
}

// worker drains the repair queue, running each job (see repair).
func (m *ReplicationManager) worker(id int) {
	defer m.wg.Done()
	m.logger.Info("repair worker started", slog.Int("worker", id))

	for {
		select {
		case <-m.ctx.Done():
			m.logger.Info("repair worker exiting", slog.Int("worker", id))
			return
		case job, ok := <-m.repairQ:
			if !ok {
				return
			}
			m.repair(job)
		}
	}
}

// repair copies job's chunk to its target, with retry, releases the job's
// in-flight slot and reports the outcome to metadata.
//
// The slot is released before the report, whose retries may last
// reportWindow (a minute): metadata may meanwhile time the job out and
// dispatch the same chunk to the same target again, and that dispatch must
// run, not be dropped as a duplicate of a copy that is already over.
func (m *ReplicationManager) repair(job RepairJob) {
	m.logger.Info("repair worker picked job",
		slog.String("jobId", job.JobID),
		slog.String("chunkId", job.ChunkID),
		slog.String("target", job.Target),
	)
	// A corrupt source stays corrupt, so it ends the retries: the closure
	// keeps its error and returns nil to stop policy.Do.
	var corruptErr error
	err := m.policy.Do(m.ctx, func() error {
		err := m.copyChunk(m.ctx, job)
		if errors.As(err, new(chunk.ErrCorruptBlock)) {
			corruptErr = err
			return nil
		}
		return err
	})
	if corruptErr != nil {
		err = corruptErr
	}
	m.inflightMu.Lock()
	delete(m.inflight, job.ChunkID+":"+job.Target)
	m.inflightMu.Unlock()

	report := &pb_meta.ReportRepairResultRequest{
		JobId:         job.JobID,
		JobSucceed:    err == nil,
		NodeId:        m.nodeID,
		TargetNodeId:  job.TargetNodeID,
		DispatchToken: job.DispatchToken,
	}
	if err != nil {
		report.Error = err.Error()
		m.logger.Info("repair worker: job failed after retries",
			slog.String("jobId", job.JobID),
			slog.String("chunkId", job.ChunkID),
			slog.String("target", job.Target),
			slog.String("error", err.Error()),
		)
	} else {
		m.logger.Info("repair worker: job succeeded",
			slog.String("jobId", job.JobID),
			slog.String("chunkId", job.ChunkID),
		)
	}

	if reportErr := m.report(report); reportErr != nil {
		m.logger.Warn("repair worker: failed to report repair result",
			slog.String("jobId", job.JobID),
			slog.String("chunkId", job.ChunkID),
			slog.Bool("succeeded", report.JobSucceed),
			slog.String("error", reportErr.Error()),
		)
	}
}

// report sends a repair result to metadata, retrying with backoff until it
// is recorded, metadata no longer knows the job (NotFound) or rejects the
// report (InvalidArgument), reportWindow passes or the manager stops.
//
// Only the report tells metadata the job is over: lost, it leaves the job
// in-progress, blocking any other repair of the chunk, until the
// scheduler's job timeout (2 min by default). One attempt (with the leader
// client's own short retries) is easily lost to a leader election, during
// which no leader answers and a proposal may fail. Retrying is safe: the
// scheduler ignores a report that no longer matches the job's dispatch or
// state, duplicates included.
func (m *ReplicationManager) report(req *pb_meta.ReportRepairResultRequest) error {
	deadline := time.Now().Add(m.reportWindow)
	wait := m.reportBackoff
	for {
		ctx, cancel := context.WithTimeout(m.ctx, repairReportTimeout)
		_, err := m.metaclient.ReportRepairResult(ctx, req)
		cancel()
		switch status.Code(err) {
		case codes.OK:
			return nil
		case codes.NotFound, codes.InvalidArgument:
			return err
		}
		if time.Now().Add(wait).After(deadline) {
			return fmt.Errorf("gave up after %v: %w", m.reportWindow, err)
		}
		m.logger.Info("repair worker: report failed, retrying",
			slog.String("jobId", req.JobId), slog.String("error", err.Error()), slog.Duration("in", wait))
		select {
		case <-m.ctx.Done():
			return err
		case <-time.After(wait):
		}
		wait = min(2*wait, repairReportMaxBackoff)
	}
}
