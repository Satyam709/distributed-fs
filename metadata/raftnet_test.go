package metadata

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// A dial through the stream layer reaches its Accept, and bytes flow both
// ways. Addr reports the advertise address when one is given.
func TestTCPStreamLayer_DialAccept(t *testing.T) {
	layer, err := newTCPStreamLayer("127.0.0.1:0", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = layer.Close() })

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := layer.Accept()
		if err == nil {
			accepted <- c
		}
		close(accepted)
	}()

	client, err := layer.Dial(raft.ServerAddress(layer.Addr().String()), time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	var server net.Conn
	select {
	case server = <-accepted:
		require.NotNil(t, server, "Accept failed")
	case <-time.After(5 * time.Second):
		t.Fatal("Accept never returned the dialled connection")
	}
	t.Cleanup(func() { _ = server.Close() })

	_, err = client.Write([]byte("ping"))
	require.NoError(t, err)
	buf := make([]byte, 4)
	_, err = io.ReadFull(server, buf)
	require.NoError(t, err)
	assert.Equal(t, "ping", string(buf))

	// After Close, Accept fails and dials are refused.
	require.NoError(t, layer.Close())
	_, err = layer.Accept()
	require.Error(t, err)

	// An advertise address is what Addr reports.
	adv := &net.TCPAddr{IP: net.ParseIP("10.1.2.3"), Port: 7000}
	advLayer, err := newTCPStreamLayer("127.0.0.1:0", adv)
	require.NoError(t, err)
	t.Cleanup(func() { _ = advLayer.Close() })
	assert.Equal(t, adv.String(), advLayer.Addr().String())

	// An unspecified bind address with no advertise address is not
	// advertisable, as with raft.NewTCPTransport.
	_, err = newTCPStreamLayer("0.0.0.0:0", nil)
	require.Error(t, err)
}

// countingLayer counts the dials made through it.
type countingLayer struct {
	raft.StreamLayer
	dials *atomic.Int64
}

func (c countingLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	c.dials.Add(1)
	return c.StreamLayer.Dial(addr, timeout)
}

// The stream layer wrapper given with WithRaftStreamLayer carries the raft
// traffic of a 3-node cluster, WithGRPCServerOptions reaches the gRPC
// server (the followers' registration calls pass its interceptor), and
// WithGRPCDialOptions reaches the node's own outgoing calls (the same
// registration calls pass its client interceptor).
func TestWithRaftStreamLayer_WrapperIsUsed(t *testing.T) {
	var dials, unary, outgoing atomic.Int64
	wrap := func(l raft.StreamLayer) raft.StreamLayer {
		return countingLayer{StreamLayer: l, dials: &dials}
	}
	countUnary := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		unary.Add(1)
		return h(ctx, req)
	}
	countOutgoing := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		outgoing.Add(1)
		return invoker(ctx, method, req, reply, cc, opts...)
	}

	const n = 3
	raftAddrs := make([]string, n)
	for i := range raftAddrs {
		raftAddrs[i] = freeAddr(t)
	}
	apps := make([]*MetadataApp, n)
	for i := range n {
		cfg := DefaultNodeConfig()
		cfg.NodeID = fmt.Sprintf("wrap-%d", i+1)
		cfg.GRPCAddr = "127.0.0.1:0"
		cfg.RaftAddr = raftAddrs[i]
		cfg.RaftDir = t.TempDir()
		cfg.Bootstrap = i == 0
		cfg.HeartbeatTimeout = 500 * time.Millisecond
		cfg.ElectionTimeout = 500 * time.Millisecond
		cfg.PeerAddrs = map[string]string{}
		for j, addr := range raftAddrs {
			if j != i {
				cfg.PeerAddrs[fmt.Sprintf("wrap-%d", j+1)] = addr
			}
		}
		app, err := NewMetadataApp(cfg,
			WithRaftStreamLayer(wrap),
			WithGRPCServerOptions(grpc.ChainUnaryInterceptor(countUnary)),
			WithGRPCDialOptions(grpc.WithChainUnaryInterceptor(countOutgoing)),
		)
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

	require.Eventually(t, func() bool {
		for _, app := range apps {
			if app.ready.IsLeader() {
				return true
			}
		}
		return false
	}, 15*time.Second, 20*time.Millisecond, "no leader elected")
	assert.Positive(t, dials.Load(), "raft dialled around the wrapper")
	require.Eventually(t, func() bool { return unary.Load() > 0 },
		15*time.Second, 20*time.Millisecond, "no unary call passed the server interceptor")
	require.Eventually(t, func() bool { return outgoing.Load() > 0 },
		15*time.Second, 20*time.Millisecond, "no outgoing call passed the client interceptor")
}
