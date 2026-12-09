package metadata

import (
	"net"
	"path/filepath"
	"testing"
	"time"

	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/require"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

func TestNewRaftNode_BootstrapTwiceSucceeds(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultNodeConfig()
	cfg.NodeID = "boot-1"
	cfg.RaftAddr = freeAddr(t)
	cfg.RaftDir = dir
	cfg.Bootstrap = true
	cfg.HeartbeatTimeout = 1 * time.Second
	cfg.ElectionTimeout = 1 * time.Second

	start := func() {
		store, err := raftboltdb.New(raftboltdb.Options{Path: filepath.Join(dir, "raft.db")})
		require.NoError(t, err)
		r, err := NewRaftNode(RaftConfig{
			Config:      cfg,
			FSM:         fsm.NewEmptyMetadataFsm(logging.NewCLogger()),
			LogStore:    store,
			StableStore: store,
		})
		require.NoError(t, err)
		require.NoError(t, r.Shutdown().Error())
		require.NoError(t, store.Close())
	}

	start()
	start() // second start on the same dir with Bootstrap=true must not fail
}
