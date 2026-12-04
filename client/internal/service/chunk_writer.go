package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/satyam709/distributed-fs/client/internal/chunker"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/internal/checksum"
	"github.com/satyam709/distributed-fs/internal/pipeline"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	// ErrInsufficientReplicas means a chunk's pipeline fell below the write
	// quorum and metadata had no node to replace the failed ones.
	ErrInsufficientReplicas = errors.New("upload: fewer pipeline nodes than the write quorum")
	// ErrUploadExpired means metadata no longer knows the upload: the file
	// was deleted, or its upload lease expired. Retrying cannot help.
	ErrUploadExpired = errors.New("upload: the upload is no longer in progress")
)

// chunkPlan is where and how a chunk is written: its pipeline, primary
// first, the write quorum W and the replication factor.
type chunkPlan struct {
	Chain    []metadataclient.Node
	MinWrite int
	RF       int
}

// writeChunk writes one chunk through its pipeline and commits it once at
// least MinWrite nodes confirm it. A failed run blames nodes: they are
// dropped from the chain, excluded from later picks, and the chain is
// topped back up to RF through ReplacePipelineNode before the next run,
// which carries a higher, clock-based generation. It returns nil only after CommitChunk
// succeeded.
func (s *UploadService) writeChunk(ctx context.Context, fileID string, d chunker.ChunkDescriptor, data []byte, p chunkPlan) error {
	// An unknown quorum (zero) must never reach the loop: W = 0 would
	// commit a chunk that no node confirmed.
	if p.MinWrite < 1 || p.RF < p.MinWrite {
		return fmt.Errorf("chunk %s: invalid write plan: write quorum %d, replication factor %d", d.ChunkID, p.MinWrite, p.RF)
	}
	chain := dedupByID(p.Chain)
	var excluded []string
	var gen uint64
	sha := checksum.Compute(data)
	size := int64(len(data))

	var lastErr error
	for attempt := 1; attempt <= s.cfg.RetryAttempts; attempt++ {
		if len(chain) < p.RF {
			nodes, _, _, err := s.metadata.ReplacePipelineNode(ctx, d.ChunkID, fileID, union(excluded, nodeIDsOf(chain)), p.RF-len(chain))
			switch status.Code(err) {
			case codes.OK:
				chain = dedupByID(append(chain, nodes...))
			case codes.ResourceExhausted:
				// No node to add: write to what is left if it meets W.
			case codes.NotFound:
				return fmt.Errorf("%w: chunk %s: %w", ErrUploadExpired, d.ChunkID, err)
			default:
				return fmt.Errorf("chunk %s: %w", d.ChunkID, err)
			}
		}
		if len(chain) < p.MinWrite {
			err := fmt.Errorf("%w: chunk %s has %d, needs %d", ErrInsufficientReplicas, d.ChunkID, len(chain), p.MinWrite)
			if lastErr != nil {
				err = fmt.Errorf("%w; last failure: %w", err, lastErr)
			}
			return err
		}

		// Clock based like repair's generations (R14), so a resumed or
		// retried write outranks a claim of an earlier writeChunk call
		// still being torn down; strictly increasing within the call.
		gen = max(gen+1, uint64(time.Now().UnixNano()))
		res, err := s.storage.WriteChunk(ctx, chain, pipeline.Header{
			ChunkID: d.ChunkID, FileID: fileID, Generation: gen, Size: size, SHA256: sha,
		}, data)
		if err != nil {
			return fmt.Errorf("chunk %s: %w", d.ChunkID, err)
		}

		if ok := res.Confirmed(sha); len(ok) >= p.MinWrite {
			err := s.metadata.CommitChunk(ctx, d.ChunkID, fileID, nodeIDsOf(ok), sha, size)
			switch status.Code(err) {
			case codes.OK:
				return nil
			case codes.NotFound:
				return fmt.Errorf("%w: chunk %s: %w", ErrUploadExpired, d.ChunkID, err)
			case codes.ResourceExhausted:
				// A confirmed node died before the commit: run again.
				lastErr = err
			default:
				return fmt.Errorf("chunk %s: %w", d.ChunkID, err)
			}
		} else {
			lastErr = res.Err()
		}
		log.Printf("upload: chunk %s attempt %d (generation %d) failed: %v", d.ChunkID, attempt, gen, lastErr)

		blamed := nodeIDsOf(res.Blamed())
		excluded = union(excluded, blamed)
		chain = slices.DeleteFunc(chain, func(n metadataclient.Node) bool { return slices.Contains(blamed, n.ID) })

		if attempt < s.cfg.RetryAttempts {
			select {
			case <-ctx.Done():
				return fmt.Errorf("chunk %s: %w", d.ChunkID, ctx.Err())
			case <-time.After(s.cfg.RetryPolicy().Backoff(attempt)):
			}
		}
	}
	return fmt.Errorf("chunk %s: %d attempts failed: %w", d.ChunkID, s.cfg.RetryAttempts, lastErr)
}

// dedupByID returns a new chain holding the first occurrence of each node.
func dedupByID(chain []metadataclient.Node) []metadataclient.Node {
	out := make([]metadataclient.Node, 0, len(chain))
	for _, n := range chain {
		if !slices.ContainsFunc(out, func(o metadataclient.Node) bool { return o.ID == n.ID }) {
			out = append(out, n)
		}
	}
	return out
}

func nodeIDsOf(nodes []metadataclient.Node) []string {
	ids := make([]string, len(nodes))
	for i, n := range nodes {
		ids[i] = n.ID
	}
	return ids
}

// union returns a new slice holding a followed by the entries of b it lacks.
func union(a, b []string) []string {
	out := slices.Clone(a)
	for _, id := range b {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}
