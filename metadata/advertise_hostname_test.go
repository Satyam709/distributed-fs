package metadata

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A cluster whose raft advertise addresses are hostnames (as in Docker,
// where nodes advertise "metadata-1:5001") must keep those addresses as
// given. raft.Leader() reports the leader's advertised address and the FSM
// keys each node by the address it registered under, so the two must be
// the same string: otherwise followers cannot resolve the leader's gRPC
// address, every redirect and follower registration fails, and the
// followers never appear in the registry.
func TestHostnameAdvertise_FollowersRegisterAndRedirect(t *testing.T) {
	const n = 3
	type addrs struct{ bind, advertise string }
	nodes := make([]addrs, n)
	for i := range nodes {
		bind := freeAddr(t)
		_, port, err := net.SplitHostPort(bind)
		require.NoError(t, err)
		nodes[i] = addrs{bind: bind, advertise: net.JoinHostPort("localhost", port)}
	}

	apps := make([]*MetadataApp, n)
	for i := range n {
		cfg := DefaultNodeConfig()
		cfg.NodeID = fmt.Sprintf("host-%d", i+1)
		cfg.GRPCAddr = "127.0.0.1:0"
		cfg.RaftAddr = nodes[i].bind
		cfg.RaftAdvertise = nodes[i].advertise
		cfg.RaftDir = t.TempDir()
		cfg.Bootstrap = i == 0
		cfg.HeartbeatTimeout = 500 * time.Millisecond
		cfg.ElectionTimeout = 500 * time.Millisecond
		cfg.PeerAddrs = map[string]string{}
		for j, a := range nodes {
			if j != i {
				cfg.PeerAddrs[fmt.Sprintf("host-%d", j+1)] = a.advertise
			}
		}
		app, err := NewMetadataApp(cfg)
		require.NoError(t, err)
		apps[i] = app
	}
	for _, app := range apps {
		require.NoError(t, app.Run(context.Background()))
	}
	t.Cleanup(func() {
		for _, app := range apps {
			_ = app.Shutdown(context.Background())
		}
	})

	// raft reports the leader by the hostname it advertised, not by the
	// IP that hostname resolves to.
	require.Eventually(t, func() bool {
		for _, app := range apps {
			if string(app.raft.Leader()) == "" {
				return false
			}
		}
		return true
	}, 15*time.Second, 20*time.Millisecond, "no leader elected")
	for _, app := range apps {
		assert.Contains(t, []string{nodes[0].advertise, nodes[1].advertise, nodes[2].advertise},
			string(app.raft.Leader()), "%s sees the leader under an unadvertised address", app.Config.NodeID)
	}

	// Every node, followers included, ends up registered with its gRPC
	// address in every replica's FSM, and every node can resolve the
	// leader it sees for a redirect.
	require.Eventually(t, func() bool {
		for _, app := range apps {
			for _, a := range nodes {
				e, err := app.FSM.GetMetadataNodeByRaftAddr(a.advertise)
				if err != nil || e.GrpcAddr == "" {
					return false
				}
			}
			if _, err := app.FSM.GetMetadataNodeByRaftAddr(string(app.raft.Leader())); err != nil {
				return false
			}
		}
		return true
	}, 20*time.Second, 50*time.Millisecond, "followers never registered under their advertised raft addresses")
}
