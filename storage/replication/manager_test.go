package replication_test

import (
	"context"
	"net"
	"testing"

	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/replication"
	"github.com/satyam709/distributed-fs/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// fakeReplicationServer is an in-process peer that records received chunks.
type fakeReplicationServer struct {
	pb_storage.UnimplementedReplicationServiceServer
	received map[string][]byte
}

func (f *fakeReplicationServer) ReplicateChunk(
	stream grpc.BidiStreamingServer[pb_storage.ReplicateChunkRequest, pb_storage.ReplicateChunkResponse],
) error {
	var chunkId string
	var data []byte
	for {
		frame, err := stream.Recv()
		if err != nil {
			break
		}
		if frame.IsFirst {
			chunkId = frame.ChunkId
		}
		data = append(data, frame.Data...)
		if frame.IsLast {
			f.received[chunkId] = data
			_ = stream.Send(&pb_storage.ReplicateChunkResponse{
				Ok:      true,
				IsFinal: true,
				ChunkId: chunkId,
			})
			break
		}
		_ = stream.Send(&pb_storage.ReplicateChunkResponse{Ok: true})
	}
	return nil
}

// startFakePeer starts an in-process gRPC server and returns its address.
func startFakePeer(t *testing.T) (*fakeReplicationServer, string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	fake := &fakeReplicationServer{received: make(map[string][]byte)}
	pb_storage.RegisterReplicationServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.GracefulStop)
	return fake, lis.Addr().String()
}

// makeManager creates a ReplicationManager backed by a real DiskStore.
func makeManager(t *testing.T) (*replication.ReplicationManager, store.Store) {
	t.Helper()
	return makeManagerWith(t, &metaclient.MockMetaForNode{})
}

// TestReplicationManager_ReplicateToNodes_AllSucceed fans out a chunk to two
// in-process peers and verifies both received the full payload.
func TestReplicationManager_ReplicateToNodes_AllSucceed(t *testing.T) {
	mgr, ds := makeManager(t)
	payload := []byte("hello replication world 1234567890abcdefgh") // >4 chars for shard
	writeChunk(t, ds, mgr_chunkId, payload)

	fake1, addr1 := startFakePeer(t)
	fake2, addr2 := startFakePeer(t)

	ctx := context.Background()
	err := mgr.ReplicateToNodes(ctx, mgr_chunkId, []string{addr1, addr2}, false)
	require.NoError(t, err)

	assert.Equal(t, payload, fake1.received[mgr_chunkId])
	assert.Equal(t, payload, fake2.received[mgr_chunkId])
}

// TestReplicationManager_ReplicateToNodes_NoTargets returns nil immediately.
func TestReplicationManager_ReplicateToNodes_NoTargets(t *testing.T) {
	mgr, ds := makeManager(t)
	writeChunk(t, ds, mgr_chunkId, []byte("payload 0123456789ab"))
	err := mgr.ReplicateToNodes(context.Background(), mgr_chunkId, nil, false)
	assert.NoError(t, err)
}

// TestReplicationManager_ReplicateToNodes_QuorumFailed verifies that when all
// targets are unreachable the manager returns an error.
func TestReplicationManager_ReplicateToNodes_QuorumFailed(t *testing.T) {
	mgr, ds := makeManager(t)
	writeChunk(t, ds, mgr_chunkId, []byte("payload 0123456789ab"))

	// Use non-listening addresses so all dials succeed but streams fail immediately.
	err := mgr.ReplicateToNodes(
		context.Background(),
		mgr_chunkId,
		[]string{"127.0.0.1:1", "127.0.0.1:2"},
		false,
	)
	assert.Error(t, err, "quorum should fail when all targets are unreachable")
}
