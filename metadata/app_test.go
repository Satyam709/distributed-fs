package metadata

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/metadata/leadership"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newLeaderRaft is a Raft that is leader in term 1 and whose barriers succeed.
type newLeaderRaft struct{}

func (newLeaderRaft) State() raft.RaftState             { return raft.Leader }
func (newLeaderRaft) CurrentTerm() uint64               { return 1 }
func (newLeaderRaft) Barrier(time.Duration) raft.Future { return doneFuture{} }

type doneFuture struct{}

func (doneFuture) Error() error { return nil }

// The proposer shared by the leader-local components reports leadership
// only once the new leader's FSM has caught up.
func TestRaftProposer_LeaderOnlyOnceCaughtUp(t *testing.T) {
	ready := leadership.NewReadiness(newLeaderRaft{}, time.Second)
	p := &raftProposer{ready: ready}

	assert.False(t, p.IsLeader(), "raft leader, but earlier terms may not be applied yet")
	require.True(t, ready.CatchUp(context.Background()))
	assert.True(t, p.IsLeader())
}

// A single-node app becomes a caught-up leader, and Shutdown ends its
// leadership loop even though the context passed to Run is never cancelled.
func TestApp_LeadershipLifecycle(t *testing.T) {
	cfg := DefaultNodeConfig()
	cfg.NodeID = "app-1"
	cfg.GRPCAddr = "127.0.0.1:0"
	cfg.RaftAddr = freeAddr(t)
	cfg.RaftDir = t.TempDir()
	cfg.Bootstrap = true
	app, err := NewMetadataApp(cfg)
	require.NoError(t, err)

	require.NoError(t, app.Run(context.Background()))
	require.Eventually(t, app.ready.IsLeader, 10*time.Second, 10*time.Millisecond)

	require.NoError(t, app.Shutdown(context.Background()))
	select {
	case <-app.leadershipDone:
	default:
		t.Fatal("the leadership loop outlived Shutdown")
	}
}

// A NewMetadataApp that fails to bind its raft address releases the raft
// log store, so a retry on the same RaftDir with another address succeeds
// instead of blocking on bolt's file lock.
func TestNewMetadataApp_RaftBindFailure_ReleasesStore(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = busy.Close() })

	cfg := DefaultNodeConfig()
	cfg.NodeID = "bind-1"
	cfg.GRPCAddr = "127.0.0.1:0"
	cfg.RaftAddr = busy.Addr().String()
	cfg.RaftDir = t.TempDir()
	cfg.Bootstrap = true
	_, err = NewMetadataApp(cfg)
	require.Error(t, err)
	require.True(t, errors.Is(err, syscall.EADDRINUSE), "want EADDRINUSE, got %v", err)

	cfg.RaftAddr = freeAddr(t)
	type result struct {
		app *MetadataApp
		err error
	}
	done := make(chan result, 1)
	go func() {
		app, err := NewMetadataApp(cfg)
		done <- result{app, err}
	}()
	select {
	case r := <-done:
		require.NoError(t, r.err)
		require.NoError(t, r.app.Shutdown(context.Background()))
	case <-time.After(10 * time.Second):
		t.Fatal("NewMetadataApp on the same RaftDir blocked: the failed attempt kept the raft log store open")
	}
}
