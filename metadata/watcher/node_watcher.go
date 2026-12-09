// Package watcher provides the NodeWatcher component, which runs on the
// Raft leader and periodically sweeps the NodeRegistry to detect storage
// nodes that have missed heartbeats.
//
// Liveness timestamps are leader-local: they are recorded by Observe (called
// from the heartbeat handler) and are never replicated. A node that stops
// heartbeating is first marked suspect (CmdMarkNodeSuspect) and later dead
// (CmdMarkNodeDead), at which point repair is triggered for its chunks.
// When a node gains leadership it has no heartbeat history, so every node's
// "last seen" falls back to the moment leadership was gained; this gives
// healthy nodes a full DeadTimeout to heartbeat before they can be declared
// dead.
package watcher

import (
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
)

// Proposer abstracts the two Raft operations the watcher needs:
// checking leadership and proposing commands. This allows unit
// testing without a real Raft instance.
type Proposer interface {
	// IsLeader reports whether this node is currently the Raft leader.
	IsLeader() bool
	// Propose submits a MetadataCommand to the Raft cluster.
	Propose(cmd fsm.MetadataCommand) error
}

// RepairTriggerer is satisfied by the RepairScheduler (or a mock).
// It decouples the watcher from the scheduler's concrete type.
type RepairTriggerer interface {
	// TriggerRepair initiates re-replication for all chunks that had
	// a replica on the given (now dead) node.
	TriggerRepair(deadNodeID string)
}

// WatcherConfig holds the NodeWatcher timing parameters.
type WatcherConfig struct {
	// SuspectTimeout is how long without a heartbeat before an alive node
	// is marked suspect.
	SuspectTimeout time.Duration
	// DeadTimeout is how long without a heartbeat before a node is marked
	// dead and repair is triggered. It must exceed SuspectTimeout.
	DeadTimeout time.Duration
	// Interval is the sweep period.
	Interval time.Duration
	// Now returns the current time; nil means time.Now. Tests inject a
	// fake clock here.
	Now func() time.Time
}

// NodeWatcher periodically sweeps the NodeRegistry on the leader to
// detect suspect and dead storage nodes. It is safe for concurrent use.
type NodeWatcher struct {
	fsm      *fsm.MetadataFSM
	proposer Proposer
	repair   RepairTriggerer
	cfg      WatcherConfig
	logger   *logging.CLogger

	mu          sync.Mutex
	lastSeen    map[string]time.Time // leader-local heartbeat times
	leaderSince time.Time            // fallback "seen" time for unobserved nodes
	wasLeader   bool                 // leadership state seen by the previous sweep

	// stopCh is closed by Stop() to signal the sweep goroutine to exit.
	stopCh chan struct{}
}

// NewNodeWatcher constructs a NodeWatcher. Call Start() to begin sweeping.
func NewNodeWatcher(
	f *fsm.MetadataFSM,
	p Proposer,
	r RepairTriggerer,
	cfg WatcherConfig,
) *NodeWatcher {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &NodeWatcher{
		fsm:         f,
		proposer:    p,
		repair:      r,
		cfg:         cfg,
		logger:      logging.NewCLogger().With(slog.String("component", "NodeWatcher")),
		lastSeen:    make(map[string]time.Time),
		leaderSince: cfg.Now(),
		stopCh:      make(chan struct{}),
	}
}

// Start launches the background sweep loop. It blocks until Stop() is called.
func (nw *NodeWatcher) Start() {
	nw.logger.Info("NodeWatcher: starting", "interval", nw.cfg.Interval,
		"suspectTimeout", nw.cfg.SuspectTimeout, "deadTimeout", nw.cfg.DeadTimeout)

	ticker := time.NewTicker(nw.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			nw.Sweep()
		case <-nw.stopCh:
			nw.logger.Info("NodeWatcher: stopped")
			return
		}
	}
}

// Stop signals the sweep goroutine to exit. Safe to call multiple times.
func (nw *NodeWatcher) Stop() {
	select {
	case <-nw.stopCh:
		// already closed
	default:
		close(nw.stopCh)
	}
}

// Observe records that nodeID was heard from just now. It is leader-local,
// in-memory state and is not replicated.
func (nw *NodeWatcher) Observe(nodeID string) {
	now := nw.cfg.Now()
	nw.mu.Lock()
	nw.lastSeen[nodeID] = now
	nw.mu.Unlock()
}

// LastSeen returns the last time nodeID was observed by this watcher.
func (nw *NodeWatcher) LastSeen(nodeID string) (time.Time, bool) {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	t, ok := nw.lastSeen[nodeID]
	return t, ok
}

// OnLeadershipGained must be called when this metadata node becomes Raft
// leader. It discards stale heartbeat history and restarts the grace period:
// until a node heartbeats, its last-seen time is the moment of this call.
func (nw *NodeWatcher) OnLeadershipGained() {
	now := nw.cfg.Now()
	nw.mu.Lock()
	nw.leaderSince = now
	nw.lastSeen = make(map[string]time.Time)
	nw.wasLeader = true
	nw.mu.Unlock()
}

// seenAt returns the effective last-seen time for nodeID.
func (nw *NodeWatcher) seenAt(nodeID string) time.Time {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	if t, ok := nw.lastSeen[nodeID]; ok {
		return t
	}
	return nw.leaderSince
}

// Sweep inspects every node and advances alive -> suspect -> dead for nodes
// that have been silent too long. A draining node that goes silent is
// marked dead after DeadTimeout without passing through suspect: it has
// left, so its replicas must stop counting as repair sources. Dead nodes
// are skipped. It only performs work when this node is the Raft leader.
func (nw *NodeWatcher) Sweep() {
	if !nw.proposer.IsLeader() {
		nw.mu.Lock()
		nw.wasLeader = false
		nw.mu.Unlock()
		nw.logger.Debug("NodeWatcher: sweep skipped: not leader")
		return
	}

	// A sweep tick may land before the asynchronous LeaderCh consumer calls
	// OnLeadershipGained. Detect the false->true transition here so stale
	// heartbeat history is never used.
	nw.mu.Lock()
	gained := !nw.wasLeader
	nw.mu.Unlock()
	if gained {
		nw.OnLeadershipGained()
	}

	now := nw.cfg.Now()
	for _, node := range nw.fsm.GetAllNodes() {
		if node.Status == fsm.NodeStatusDead {
			continue
		}

		seen := nw.seenAt(node.NodeID)
		elapsed := now.Sub(seen)

		switch {
		case elapsed > nw.cfg.DeadTimeout:
			if !nw.stillSilent(node.NodeID, nw.cfg.DeadTimeout) {
				continue
			}
			nw.logger.Warn("NodeWatcher: node exceeded dead timeout, marking dead",
				"node_id", node.NodeID, "last_seen", seen, "elapsed", elapsed)
			// Conditional on the status seen here: a node revived since is
			// left alone.
			cmd, err := buildNodeCmd(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{
				NodeID: node.NodeID, UpdatedAt: now, ExpectStatus: node.Status,
			})
			if err != nil {
				nw.logger.Error("NodeWatcher: failed to build CmdMarkNodeDead", err, "node_id", node.NodeID)
				continue
			}
			if err := nw.proposer.Propose(cmd); err != nil {
				nw.logger.Error("NodeWatcher: failed to propose CmdMarkNodeDead", err, "node_id", node.NodeID)
				continue
			}
			if nw.repair != nil {
				nw.repair.TriggerRepair(node.NodeID)
			}

		case elapsed > nw.cfg.SuspectTimeout && node.Status == fsm.NodeStatusAlive:
			if !nw.stillSilent(node.NodeID, nw.cfg.SuspectTimeout) {
				continue
			}
			nw.logger.Warn("NodeWatcher: node exceeded suspect timeout, marking suspect",
				"node_id", node.NodeID, "last_seen", seen, "elapsed", elapsed)
			cmd, err := buildNodeCmd(fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{
				NodeID: node.NodeID, UpdatedAt: now,
			})
			if err != nil {
				nw.logger.Error("NodeWatcher: failed to build CmdMarkNodeSuspect", err, "node_id", node.NodeID)
				continue
			}
			if err := nw.proposer.Propose(cmd); err != nil {
				nw.logger.Error("NodeWatcher: failed to propose CmdMarkNodeSuspect", err, "node_id", node.NodeID)
			}
		}
	}
}

// stillSilent re-checks, just before a proposal, that nodeID has not been
// heard from for longer than timeout: a heartbeat may have arrived since
// the sweep judged it.
func (nw *NodeWatcher) stillSilent(nodeID string, timeout time.Duration) bool {
	return nw.cfg.Now().Sub(nw.seenAt(nodeID)) > timeout
}

// buildNodeCmd wraps a node command payload in a MetadataCommand.
func buildNodeCmd(typ fsm.MetadataCmdType, payload any) (fsm.MetadataCommand, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return fsm.MetadataCommand{}, err
	}
	return fsm.MetadataCommand{Type: typ, Payload: data}, nil
}
