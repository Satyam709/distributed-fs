//go:build integration

package failover

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	testutil "github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Storage dial options reach both of a storage node's clients: the metadata
// client (its heartbeats pass a unary interceptor) and the PeerDialer (the
// pipeline's forwarded WriteChunk streams pass a stream interceptor).
func TestStorageDialOptions_Applied(t *testing.T) {
	t.Parallel()

	var heartbeats, forwards atomic.Int64
	countUnary := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if method == pb_meta.MetadataService_Heartbeat_FullMethodName {
			heartbeats.Add(1)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	countStream := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if method == pb_storage.StorageService_WriteChunk_FullMethodName {
			forwards.Add(1)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}

	fc := testutil.StartFullClusterWith(t, 3, 3, testutil.FullClusterOptions{
		Storage: []testutil.StorageOption{
			testutil.FastStorage,
			testutil.WithStorageDialOptions(
				grpc.WithChainUnaryInterceptor(countUnary),
				grpc.WithChainStreamInterceptor(countStream),
			),
		},
	})
	defer fc.Shutdown()

	require.Eventually(t, func() bool { return heartbeats.Load() > 0 },
		10*time.Second, 50*time.Millisecond, "no Heartbeat passed the storage dial interceptor")

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)
	path, _ := createTestFile(t, tmpDir, 1000)
	_, err := client.Upload(context.Background(), path, "dial-options.bin", nil)
	require.NoError(t, err)
	assert.Positive(t, forwards.Load(), "no forwarded WriteChunk passed the PeerDialer's interceptor")
}

// A follower stopped and restarted on its raft dir and raft address rejoins
// the cluster: a write the leader commits while it is down is applied on
// it once it is back, and its new gRPC address is reachable.
func TestRestartMetaNode_RejoinsCluster(t *testing.T) {
	t.Parallel()

	mc := testutil.StartMultiMetadataCluster(t, 3)
	defer mc.Shutdown()

	leaderIdx := mc.LeaderIndex()
	require.GreaterOrEqual(t, leaderIdx, 0, "cluster must have a leader")
	followerIdx := mc.FollowerIndices()[0]
	raftAddr := mc.Apps[followerIdx].Config.RaftAdvertiseAddr()
	grpcAddr := mc.Addrs[followerIdx]

	mc.StopMetaNode(followerIdx)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := mc.Clients[leaderIdx].RegisterNode(ctx, &pb_meta.RegisterNodeRequest{
		NodeId:    "restart-probe",
		Address:   "127.0.0.1:1",
		FreeSpace: 1 << 20,
	})
	require.NoError(t, err)

	mc.RestartMetaNode(t, followerIdx)
	app := mc.Apps[followerIdx]
	assert.Equal(t, raftAddr, app.Config.RaftAdvertiseAddr(), "raft address changed across the restart")
	assert.Equal(t, app.BoundGRPCAddr(), mc.Addrs[followerIdx])
	// Its gRPC port was free again, so seed lists naming it stay valid.
	assert.Equal(t, grpcAddr, mc.Addrs[followerIdx], "gRPC address changed across the restart")

	require.Eventually(t, func() bool {
		_, err := app.FSM.GetNode("restart-probe")
		return err == nil
	}, 15*time.Second, 50*time.Millisecond, "the restarted follower never applied the leader's write")

	// The restarted node serves again: a follower answers
	// with a leader redirect (FailedPrecondition), never Unavailable.
	_, err = mc.Clients[followerIdx].ListFiles(ctx, &pb_meta.ListFilesRequest{})
	if code := status.Code(err); code != codes.OK && code != codes.FailedPrecondition {
		t.Fatalf("ListFiles on the restarted node: %v", err)
	}
}
