// Package replication — ReplicationManager: P2P fanout and repair worker pool.
package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/chunk"
	"github.com/satyam709/distributed-fs/storage/corruption"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/store"
)

const (
	maxConcurrentStreams = 8   // semaphore capacity — prevents disk/network saturation
	repairQueueCap       = 256 // buffered repair job channel
	numRepairWorkers     = 4
	fanoutTimeout        = 30 * time.Second
	repairReportTimeout  = 10 * time.Second // bounds one repair result report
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

// ReplicationManager fans out chunk data to replica nodes after a primary write
// and drains a background repair queue populated by metadata heartbeat responses.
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
		ctx:        ctx,
		cancel:     cancel,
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

// ReplicateToNodes fans out chunkId to every address in targets concurrently.
//
//   - async=false: blocks until all goroutines finish (or fanoutTimeout elapses),
//     evaluates quorum (majority), returns error if quorum not met.
//   - async=true: fires goroutines and returns immediately (fire-and-forget).
func (m *ReplicationManager) ReplicateToNodes(ctx context.Context, chunkId string, targets []string, async bool) error {
	_, err := m.ReplicateToNodesWithResult(ctx, chunkId, targets, async)
	return err
}

// ReplicatorToNodes is the interface implementation that returns the list of
// successfully replicated node addresses. Used by the storage handler to
// determine which nodes confirmed the chunk for CommitChunk calls to metadata.
func (m *ReplicationManager) ReplicatorToNodes(ctx context.Context, chunkId string, targets []string, async bool) ([]string, error) {
	return m.ReplicateToNodesWithResult(ctx, chunkId, targets, async)
}

// ReplicateToNodesWithResult fans out chunkId to every address in targets concurrently
// and returns the list of successfully replicated node addresses. This is used when
// the caller needs to know which replicas succeeded (e.g., for CommitChunk).
//
//   - async=false: blocks until all goroutines finish (or fanoutTimeout elapses),
//     evaluates quorum (majority), returns successful nodes and error if quorum not met.
//   - async=true: fires goroutines and returns immediately (fire-and-forget).
func (m *ReplicationManager) ReplicateToNodesWithResult(ctx context.Context, chunkId string, targets []string, async bool) ([]string, error) {
	if len(targets) == 0 {
		return nil, nil
	}

	type result struct {
		addr string
		err  error
	}
	results := make(chan result, len(targets))

	for _, addr := range targets {
		addr := addr
		go func() {
			err := m.policy.Do(ctx, func() error {
				return m.replicateToSingleNode(ctx, chunkId, addr)
			})
			results <- result{addr: addr, err: err}
		}()
	}

	if async {
		return nil, nil
	}

	timer := time.NewTimer(fanoutTimeout)
	defer timer.Stop()

	var successCount int
	var errs []error
	var successfulNodes []string
	for range len(targets) {
		select {
		case r := <-results:
			if r.err != nil {
				m.logger.Info("ReplicationManager: replica failed",
					slog.String("chunkId", chunkId),
					slog.String("target", r.addr),
					slog.String("error", r.err.Error()),
				)
				errs = append(errs, fmt.Errorf("%s: %w", r.addr, r.err))
			} else {
				m.logger.Info("ReplicationManager: replica succeeded",
					slog.String("chunkId", chunkId),
					slog.String("target", r.addr),
				)
				successfulNodes = append(successfulNodes, r.addr)
				successCount++
			}
		case <-timer.C:
			return successfulNodes, fmt.Errorf("replication fan-out timed out after %s: %d/%d succeeded",
				fanoutTimeout, successCount, len(targets))
		case <-ctx.Done():
			return successfulNodes, ctx.Err()
		}
	}

	quorum := len(targets)/2 + 1
	if successCount < quorum {
		return successfulNodes, fmt.Errorf("replication quorum not met: %d/%d succeeded (need %d): %w",
			successCount, len(targets), quorum, errors.Join(errs...))
	}
	return successfulNodes, nil
}

// replicateToSingleNode opens a ReplicateChunk bidi stream to address and
// pipes the chunk stored in m.store to the receiving node.
func (m *ReplicationManager) replicateToSingleNode(ctx context.Context, chunkId, address string) error {
	// Acquire semaphore slot.
	select {
	case m.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-m.sem }()

	reader, err := chunk.NewChunkReader(chunkId, m.store, 0 /* default 32 KiB */)
	if err != nil {
		return m.readError(ctx, chunkId, fmt.Errorf("open ChunkReader for %q: %w", chunkId, err))
	}
	defer reader.Close()

	conn, err := m.dialer.Get(address)
	if err != nil {
		return fmt.Errorf("dial %q: %w", address, err)
	}

	// Cancelling the stream's context on return releases the stream on
	// every early exit.
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	client := pb_storage.NewReplicationServiceClient(conn)
	stream, err := client.ReplicateChunk(streamCtx)
	if err != nil {
		return fmt.Errorf("open ReplicateChunk stream to %q: %w", address, err)
	}

	isFirst := true
	for {
		frame, nextErr := reader.Next()
		if nextErr == io.EOF {
			break
		}
		if nextErr != nil {
			return m.readError(ctx, chunkId, fmt.Errorf("read frame for %q: %w", chunkId, nextErr))
		}

		req := &pb_storage.ReplicateChunkRequest{
			ChunkId: chunkId,
			Data:    frame.Data,
			IsFirst: isFirst,
			IsLast:  frame.IsLast,
		}
		isFirst = false

		if sendErr := stream.Send(req); sendErr != nil {
			return fmt.Errorf("send frame for %q to %q: %w", chunkId, address, sendErr)
		}

		// Recv per-frame ack for flow control.
		ack, recvErr := stream.Recv()
		if recvErr != nil {
			m.logger.Info("recv err", "err", recvErr.Error())

			return fmt.Errorf("recv ack from %q: %w", address, recvErr)
		}
		if !ack.Ok {
			return fmt.Errorf("negative ack from %q for chunk %q", address, chunkId)
		}

		if frame.IsLast {
			break
		}
	}

	// Close send side and read final response.
	if err := stream.CloseSend(); err != nil {
		return fmt.Errorf("close send to %q: %w", address, err)
	}

	// we dont expect a legit response upon send stream closure
	// only error is useful to check
	_, err = stream.Recv()
	if err != nil && err != io.EOF {
		return fmt.Errorf("recv final response from %q: %w", address, err)
	}

	m.logger.Info("replicateToSingleNode: success",
		slog.String("chunkId", chunkId),
		slog.String("address", address),
	)
	return nil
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

// repair copies job's chunk to its target, with retry, reports the outcome
// to metadata and releases the job's in-flight slot.
func (m *ReplicationManager) repair(job RepairJob) {
	defer func() {
		m.inflightMu.Lock()
		delete(m.inflight, job.ChunkID+":"+job.Target)
		m.inflightMu.Unlock()
	}()

	m.logger.Info("repair worker picked job",
		slog.String("jobId", job.JobID),
		slog.String("chunkId", job.ChunkID),
		slog.String("target", job.Target),
	)
	err := m.policy.Do(m.ctx, func() error {
		return m.replicateToSingleNode(m.ctx, job.ChunkID, job.Target)
	})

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

	ctx, cancel := context.WithTimeout(m.ctx, repairReportTimeout)
	defer cancel()
	if _, reportErr := m.metaclient.ReportRepairResult(ctx, report); reportErr != nil {
		m.logger.Warn("repair worker: failed to report repair result",
			slog.String("jobId", job.JobID),
			slog.String("chunkId", job.ChunkID),
			slog.Bool("succeeded", report.JobSucceed),
			slog.String("error", reportErr.Error()),
		)
	}
}
