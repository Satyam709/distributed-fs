package storage

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/service"
	"github.com/satyam709/distributed-fs/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func makeNode(t *testing.T, addr string, opts ...NodeOption) *StorageNode {
	t.Helper()

	dir := t.TempDir()
	cs, err := store.NewChecksumIndexBoltDB[[]byte](store.ByteCodec{},
		store.WithDbPath[[]byte](dir),
	)
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	journal := service.NewJournal()
	ds, err := store.NewDiskStore(
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(64*1024*1024),
		store.WithChecksumStore(cs),
		store.WithChangeListener(journal),
	)
	require.NoError(t, err)

	node, err := NewStorageNode(
		StorageNodeConfig{
			GRPCAddr:          addr,
			Timeout:           5 * time.Second,
			NodeID:            "test-node-1",
			MetadataAddrs:     []string{":3000"},
			DataDir:           dir,
			ReplicationFactor: 3,
			HeartbeatInterval: 3 * time.Second,
			RetryMaxAttempts:  1,
			RetryBaseBackoff:  10 * time.Millisecond,
			RetryMaxBackoff:   100 * time.Millisecond,
			RPCTimeout:        5 * time.Second,

			FullBlockReportInterval: time.Minute,
			ShutdownTimeout:         5 * time.Second,
			PipelineWindow:          DefaultStoragePipelineWindow,
			PipelineAckTimeout:      DefaultStoragePipelineAckTimeout,
		},
		logging.NewCLogger(),
		ds,
		&metaclient.MockMetaForNode{},
		journal,
		opts...,
	)
	require.NoError(t, err)
	return node
}

// ---------------------------------------------------------------------------
// StorageNode tests
// ---------------------------------------------------------------------------

// TestStorageNode_StartAndStop verifies that the node binds a listener,
// serves gRPC traffic (just that Start doesn't error), and shuts down cleanly.
func TestStorageNode_StartAndStop(t *testing.T) {
	node := makeNode(t, ":0") // OS picks an available port
	require.NoError(t, node.Start())
	node.Stop() // must not hang or panic
}

// TestStorageNode_WithServerOptions_InstallsInterceptor checks that server
// options passed with WithServerOptions reach the node's gRPC server.
func TestStorageNode_WithServerOptions_InstallsInterceptor(t *testing.T) {
	var calls atomic.Int32
	count := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		calls.Add(1)
		return h(ctx, req)
	}
	node := makeNode(t, "127.0.0.1:0", WithServerOptions(grpc.UnaryInterceptor(count)))
	require.NoError(t, node.Start())
	t.Cleanup(node.Stop)

	conn, err := grpc.NewClient(node.BoundAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = pb_storage.NewStorageServiceClient(conn).VerifyChunk(ctx, &pb_storage.VerifyChunkRequest{ChunkId: "absent"})

	assert.Equal(t, int32(1), calls.Load(), "the interceptor must see the VerifyChunk call")
}

// TestStorageNode_Stop_BeforeStart checks that calling Stop on a node that
// was never started is a safe no-op.
func TestStorageNode_Stop_BeforeStart(t *testing.T) {
	node := makeNode(t, ":0")
	assert.NotPanics(t, node.Stop, "Stop before Start must be a no-op")
}

// TestStorageNode_Start_InvalidPort ensures Start returns a non-nil error
// when the bind address is invalid/unusable.
func TestStorageNode_Start_InvalidPort(t *testing.T) {
	node := makeNode(t, "invalid-address-!!!")
	err := node.Start()
	assert.Error(t, err, "Start with bad address should return an error")
}

// TestStorageNode_Stop_Idempotent confirms multiple Stop calls after Start
// don't panic or deadlock.
func TestStorageNode_Stop_Idempotent(t *testing.T) {
	node := makeNode(t, ":0")
	require.NoError(t, node.Start())
	assert.NotPanics(t, node.Stop)
	// Second Stop: the shutdown runs once, so this is a no-op.
	assert.NotPanics(t, node.Stop)
}

// TestStorageNode_AdvertiseAddr_GetGrpcAddr verifies that when AdvertiseAddr
// is configured, GetGrpcAddr returns it instead of the actual listener address.
func TestStorageNode_AdvertiseAddr_GetGrpcAddr(t *testing.T) {
	dir := t.TempDir()
	cs, err := store.NewChecksumIndexBoltDB[[]byte](store.ByteCodec{},
		store.WithDbPath[[]byte](dir),
	)
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	journal := service.NewJournal()
	ds, err := store.NewDiskStore(
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(64*1024*1024),
		store.WithChecksumStore(cs),
		store.WithChangeListener(journal),
	)
	require.NoError(t, err)

	node, err := NewStorageNode(
		StorageNodeConfig{
			GRPCAddr:          ":0",
			AdvertiseAddr:     "storage-1:4000",
			Timeout:           5 * time.Second,
			NodeID:            "test-node-advertise",
			MetadataAddrs:     []string{":3000"},
			DataDir:           dir,
			ReplicationFactor: 3,
			HeartbeatInterval: 3 * time.Second,
			RetryMaxAttempts:  1,
			RetryBaseBackoff:  10 * time.Millisecond,
			RetryMaxBackoff:   100 * time.Millisecond,
			RPCTimeout:        5 * time.Second,

			FullBlockReportInterval: time.Minute,
			ShutdownTimeout:         5 * time.Second,
			PipelineWindow:          DefaultStoragePipelineWindow,
			PipelineAckTimeout:      DefaultStoragePipelineAckTimeout,
		},
		logging.NewCLogger(),
		ds,
		&metaclient.MockMetaForNode{},
		journal,
	)
	require.NoError(t, err)

	require.NoError(t, node.Start())
	defer node.Stop()

	assert.Equal(t, "storage-1:4000", node.GetGrpcAddr(),
		"GetGrpcAddr should return AdvertiseAddr when set")
	assert.NotEmpty(t, node.BoundAddr(),
		"BoundAddr should return the real listener address")
	assert.NotEqual(t, node.GetGrpcAddr(), node.BoundAddr(),
		"AdvertiseAddr should differ from actual listener addr")
}
