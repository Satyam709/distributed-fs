package server

import (
	"context"
	"sync"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/raftutil"
	"github.com/satyam709/distributed-fs/metadata/fsm"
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
	Raft              *raft.Raft
	FSM               *fsm.MetadataFSM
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
// The wait needs no ctx bound: a leader that cannot reach a quorum steps
// down after LeaderLeaseTimeout, which answers every pending verification,
// and MetadataApp.Shutdown drains gRPC before shutting raft down (a raft
// that is already shut down may never answer).
func (h *MetadataServiceHandler) verifyLeader(ctx context.Context) error {
	if err := h.deps.Raft.VerifyLeader().Error(); err != nil {
		return h.leaderRedirect(ctx)
	}
	return nil
}
