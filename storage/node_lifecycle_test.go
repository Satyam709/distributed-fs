package storage

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestNewStorageNode_RequiresJournal(t *testing.T) {
	node := makeNode(t, ":0")
	_, err := NewStorageNode(node.config, node.logger, node.store, node.metaClient, nil)
	assert.Error(t, err)
}

func TestStorageNode_StartFailureClosesListener(t *testing.T) {
	addr := freeAddr(t)
	node := makeNode(t, addr)
	node.store = nil // makes wiring the gRPC handlers fail after the bind

	require.Error(t, node.Start())

	lis, err := net.Listen("tcp", addr)
	require.NoError(t, err, "the failed Start must release its listener")
	require.NoError(t, lis.Close())
	assert.NotPanics(t, node.Stop, "Stop after a failed Start is a no-op")
}

func TestStorageNode_StopCancelsRPCsAfterShutdownTimeout(t *testing.T) {
	node := makeNode(t, "127.0.0.1:0")
	node.config.ShutdownTimeout = 200 * time.Millisecond
	require.NoError(t, node.Start())

	conn, err := grpc.NewClient(node.BoundAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	// A write stream that never finishes would hold GracefulStop forever.
	_, err = pb_storage.NewStorageServiceClient(conn).WriteChunk(context.Background())
	require.NoError(t, err)
	time.Sleep(50 * time.Millisecond) // let the stream reach the handler

	start := time.Now()
	stopped := make(chan struct{})
	go func() {
		node.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not fall back to a hard stop after ShutdownTimeout")
	}
	assert.GreaterOrEqual(t, time.Since(start), node.config.ShutdownTimeout,
		"the open stream was given ShutdownTimeout to finish")
}

func TestStorageNode_JournalIsStoreListener(t *testing.T) {
	node := makeNode(t, "127.0.0.1:0")
	added, _, _ := node.journal.Drain()
	assert.Empty(t, added)

	require.NoError(t, node.store.Write("abcdefgh1234", []byte("data")))
	added, _, _ = node.journal.Drain()
	assert.Equal(t, []string{"abcdefgh1234"}, added, "the store's listener is the node's journal")
}

// deregisterCounter is a metadata client that counts DeregisterNode calls.
type deregisterCounter struct {
	metaclient.MockMetaForNode
	calls atomic.Int32
}

func (d *deregisterCounter) DeregisterNode(ctx context.Context, in *pb_meta.DeregisterNodeRequest, opts ...grpc.CallOption) (*pb_meta.DeregisterNodeResponse, error) {
	d.calls.Add(1)
	return &pb_meta.DeregisterNodeResponse{}, nil
}

// A restart must not look like a drain to metadata.
func TestStorageNode_StopDoesNotDeregister(t *testing.T) {
	node := makeNode(t, "127.0.0.1:0")
	meta := &deregisterCounter{}
	node.metaClient = meta
	require.NoError(t, node.Start())

	node.Stop()

	assert.Zero(t, meta.calls.Load())
}
