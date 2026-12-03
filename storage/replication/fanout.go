package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/storage/chunk"
)

// fanoutTimeout bounds a synchronous ReplicateToNodes fan-out.
const fanoutTimeout = 30 * time.Second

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
