package metadata

import (
	"fmt"
	"net"
	"time"

	"github.com/hashicorp/raft"
)

type RaftConfig struct {
	Config      NodeConfig
	FSM         raft.FSM
	LogStore    raft.LogStore
	StableStore raft.StableStore
}

func NewRaftNode(r RaftConfig) (*raft.Raft, error) {

	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(r.Config.NodeID)
	raftConfig.HeartbeatTimeout = r.Config.HeartbeatTimeout
	raftConfig.ElectionTimeout = r.Config.ElectionTimeout
	raftConfig.SnapshotInterval = r.Config.SnapshotInterval
	raftConfig.SnapshotThreshold = r.Config.SnapshotThreshold

	advertiseAddr := r.Config.RaftAdvertiseAddr()

	addr, err := net.ResolveTCPAddr("tcp", advertiseAddr)
	if err != nil {
		return nil, fmt.Errorf("resolve raft addr: %w", err)
	}

	transport, err := raft.NewTCPTransport(
		r.Config.RaftAddr,
		addr,
		3,              // maxPool
		10*time.Second, // timeout
		nil,            // logger (nil = discard)
	)
	if err != nil {
		return nil, fmt.Errorf("create transport: %w", err)
	}

	snapshotStore, err := raft.NewFileSnapshotStore(
		r.Config.RaftDir,
		r.Config.SnapshotRetain,
		nil,
	)
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("create snapshot store: %w", err)
	}

	// Decide on bootstrapping before NewRaft touches the stores: a node that
	// already has raft state must never be bootstrapped again.
	hasState, err := raft.HasExistingState(r.LogStore, r.StableStore, snapshotStore)
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("check existing raft state: %w", err)
	}

	raftNode, err := raft.NewRaft(
		raftConfig,
		r.FSM,
		r.LogStore,
		r.StableStore,
		snapshotStore,
		transport,
	)
	if err != nil {
		_ = transport.Close()
		return nil, fmt.Errorf("create raft: %w", err)
	}

	// Bootstrap only on first-ever startup. With existing state the flag is
	// ignored, so restarting a bootstrap node is safe and idempotent.
	if r.Config.Bootstrap && !hasState {
		servers := []raft.Server{
			{
				ID:      raft.ServerID(r.Config.NodeID),
				Address: raft.ServerAddress(advertiseAddr),
			},
		}

		// add peers if this is a multi-node cluster
		for id, addr := range r.Config.PeerAddrs {
			servers = append(servers, raft.Server{
				ID:      raft.ServerID(id),
				Address: raft.ServerAddress(addr),
			})
		}

		cfg := raft.Configuration{Servers: servers}
		if err := raftNode.BootstrapCluster(cfg).Error(); err != nil {
			return nil, fmt.Errorf("bootstrap cluster: %w", err)
		}
	}

	return raftNode, nil
}
