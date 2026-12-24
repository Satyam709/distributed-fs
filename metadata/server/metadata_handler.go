package server

import (
	"context"
	"sync"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/raftutil"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/leadership"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	// maxPageSize caps ListFiles page_size.
	maxPageSize = 1000
	// defaultPageSize is used when ListFiles page_size is unset.
	defaultPageSize = 100
)

type HandlerDeps struct {
	Raft *raft.Raft
	FSM  *fsm.MetadataFSM
	// Ready tells whether this leader's FSM has caught up with its term;
	// the node RPCs and the first read of a term wait for it (see
	// awaitApplied). The app shares it with the leader-local components.
	Ready             *leadership.Readiness
	Scheduler         *scheduler.RepairScheduler
	Watcher           *watcher.NodeWatcher
	Reports           *reconcile.Worker // applies block reports off the RPC path
	TargetPlacement   placement.PlacementStrategy
	Logger            *logging.CLogger
	ReplicationFactor int
	// MinWriteReplicas is the write quorum W: the fewest confirmed replicas
	// a chunk commit needs, and the fewest placed nodes an upload starts
	// with. 1 <= W <= ReplicationFactor (config validation enforces it).
	MinWriteReplicas int
	// DeleteBatchLimit caps the chunk deletions one heartbeat response
	// carries. Must be positive (config validation enforces it).
	DeleteBatchLimit int
}

type MetadataServiceHandler struct {
	pb.UnimplementedMetadataServiceServer
	deps *HandlerDeps

	// mu guards the leader-local state below.
	mu sync.Mutex
	// term is the raft term the leader-local state belongs to.
	term            uint64
	heartbeatsCount map[string]int
}

func NewMetadataServiceHandler(deps *HandlerDeps) *MetadataServiceHandler {
	return &MetadataServiceHandler{
		deps:            deps,
		heartbeatsCount: map[string]int{},
	}
}

// resetOnNewTerm drops the leader-local per-node state, the heartbeat counts
// and the queued block reports with their deletes, the first time it is
// called in a new raft term: state from an earlier leadership is stale.
// Called at the start of the node RPCs, which only the leader serves.
func (h *MetadataServiceHandler) resetOnNewTerm() {
	term := h.deps.Raft.CurrentTerm()
	h.mu.Lock()
	defer h.mu.Unlock()
	if term == h.term {
		return
	}
	h.term = term
	clear(h.heartbeatsCount)
	h.deps.Reports.Reset()
}

// isLeader checks if the current node is the leader of the Raft cluster.
func (h *MetadataServiceHandler) isLeader() bool {
	return raftutil.IsLeader(h.deps.Raft)
}

// leaderRedirect returns a gRPC error indicating the client should connect
// to the current Raft leader instead. It sets the x-leader-grpc-addr trailer
// so the client can extract the leader address without string parsing.
func (h *MetadataServiceHandler) leaderRedirect(ctx context.Context) error {
	addr := raftutil.LeaderAddress(h.deps.Raft)
	if addr == "" {
		return status.Error(codes.Unavailable, "no leader elected yet")
	}
	// raft.Leader() reports the leader's advertised raft address, which is
	// the key the leader registered itself under in the FSM.
	entry, err := h.deps.FSM.GetMetadataNodeByRaftAddr(addr)
	if err == nil {
		_ = grpc.SetTrailer(ctx, metadata.Pairs("x-leader-grpc-addr", entry.GrpcAddr))
	} else {
		h.deps.Logger.Warn("leader redirect: leader gRPC address not registered yet",
			"leaderRaftAddr", addr, "err", err)
	}
	return status.Error(codes.FailedPrecondition, "not leader")
}

// verifyLeader confirms with a quorum that this node is still the leader
// before it serves a read from local state (linearizable reads). If
// leadership cannot be confirmed it returns the same redirect error as
// leaderRedirect so clients re-resolve the leader. Followers fail
// VerifyLeader immediately, so no separate isLeader check is needed.
//
// Being the leader is not enough: a newly elected leader may not have
// applied to its FSM entries that were committed, and acknowledged by an
// earlier leader, before it took over (a restarted node starts from its
// last snapshot and learns the commit index only once it leads). So the
// first read of each term waits for a raft barrier, which is applied only
// after every earlier entry. Later reads in the term need no barrier: an
// entry committed in the term is acknowledged only once this FSM applied
// it.
//
// The VerifyLeader wait needs no ctx bound: a leader that cannot reach a
// quorum steps down after LeaderLeaseTimeout, which answers every pending
// verification, and MetadataApp.Shutdown drains gRPC before shutting raft
// down (a raft that is already shut down may never answer).
func (h *MetadataServiceHandler) verifyLeader(ctx context.Context) error {
	if err := h.deps.Raft.VerifyLeader().Error(); err != nil {
		return h.leaderRedirect(ctx)
	}
	return h.awaitApplied(ctx)
}

// awaitApplied makes sure, once per term, that this leader's FSM has
// applied everything committed before the term began (see verifyLeader).
// It catches up through the app's leadership.Readiness, the one the
// leader-local components (repair scheduler, node watcher, report worker)
// act on, so they act too once it returns: a node RPC that hands work to
// the scheduler is not silently ignored while the app's own catch-up runs.
func (h *MetadataServiceHandler) awaitApplied(ctx context.Context) error {
	if h.deps.Ready.IsLeader() {
		return nil
	}
	done := make(chan bool, 1)
	go func() { done <- h.deps.Ready.CatchUp(ctx) }()
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case ok := <-done:
		if ok {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		return h.leaderRedirect(ctx)
	}
}
