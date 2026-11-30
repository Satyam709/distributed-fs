package replication_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/replication"
	"github.com/satyam709/distributed-fs/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

// recordingMeta records the reports a ReplicationManager sends to metadata.
type recordingMeta struct {
	metaclient.MockMetaForNode
	repairs     chan *pb_meta.ReportRepairResultRequest
	corruptions chan *pb_meta.ReportCorruptionRequest
}

func newRecordingMeta() *recordingMeta {
	return &recordingMeta{
		repairs:     make(chan *pb_meta.ReportRepairResultRequest, 16),
		corruptions: make(chan *pb_meta.ReportCorruptionRequest, 16),
	}
}

func (m *recordingMeta) ReportRepairResult(_ context.Context, in *pb_meta.ReportRepairResultRequest, _ ...grpc.CallOption) (*pb_meta.ReportRepairResultResponse, error) {
	m.repairs <- in
	return &pb_meta.ReportRepairResultResponse{Success: true}, nil
}

func (m *recordingMeta) ReportCorruption(_ context.Context, in *pb_meta.ReportCorruptionRequest, _ ...grpc.CallOption) (*pb_meta.ReportCorruptionResponse, error) {
	m.corruptions <- in
	return &pb_meta.ReportCorruptionResponse{Success: true}, nil
}

// makeManagerWith is makeManager reporting to client.
func makeManagerWith(t *testing.T, client metaclient.StorageMetadataClientInterface) (*replication.ReplicationManager, store.Store) {
	t.Helper()
	dir := t.TempDir()
	cs, err := store.NewChecksumIndexBoltDB[[]byte](store.ByteCodec{},
		store.WithDbPath[[]byte](dir),
	)
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	ds, err := store.NewDiskStore(
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(64*1024*1024),
		store.WithChecksumStore(cs),
	)
	require.NoError(t, err)

	dialer := replication.NewPeerDialer(grpc.WithTransportCredentials(insecure.NewCredentials()))
	mgr := replication.NewReplicationManager(dialer, ds, client, "test-node")
	mgr.Start()
	t.Cleanup(mgr.Stop)
	t.Cleanup(dialer.CloseAll)
	return mgr, ds
}

const mgr_chunkId = "deadbeef0123456789ab"

// writeChunk writes a chunk directly to the store for use as a replication source.
func writeChunk(t *testing.T, s store.Store, chunkId string, payload []byte) {
	t.Helper()
	require.NoError(t, s.Write(chunkId, payload))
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

// TestReplicationManager_EnqueueRepair_NonBlocking verifies that EnqueueRepair
// returns immediately (true) and a second call when queue is stuffed returns false.
func TestReplicationManager_EnqueueRepair_NonBlocking(t *testing.T) {
	dir := t.TempDir()
	cs, err := store.NewChecksumIndexBoltDB[[]byte](store.ByteCodec{},
		store.WithDbPath[[]byte](dir),
	)
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	ds, err := store.NewDiskStore(
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(64*1024*1024),
		store.WithChecksumStore(cs),
	)
	require.NoError(t, err)

	// Create a manager but DON'T call Start() so workers don't drain the queue.
	dialer := replication.NewPeerDialer(grpc.WithTransportCredentials(insecure.NewCredentials()))
	mgr := replication.NewReplicationManager(dialer, ds, &metaclient.MockMetaForNode{}, "test-node")
	// Don't start — we want to fill the queue.

	// Fill 256 slots.
	for i := range 256 {
		ok := mgr.EnqueueRepair(replication.RepairJob{
			ChunkID: mgr_chunkId,
			Target:  fmt.Sprintf("127.0.0.1:%d", i),
		})
		assert.True(t, ok, "should accept job while queue has capacity")
	}
	// 257th should be dropped (queue full).
	ok := mgr.EnqueueRepair(replication.RepairJob{ChunkID: mgr_chunkId, Target: "127.0.0.1:257"})
	assert.False(t, ok, "should drop job when queue is full")
}

// TestReplicationManager_Stop_DrainsWorkers verifies Stop waits for goroutines
// and does not panic or deadlock.
func TestReplicationManager_Stop_DrainsWorkers(t *testing.T) {
	_, addr := startFakePeer(t)
	mgr, ds := makeManager(t)
	writeChunk(t, ds, mgr_chunkId, []byte("payload 0123456789ab"))
	_ = mgr.EnqueueRepair(replication.RepairJob{ChunkID: mgr_chunkId, Target: addr})

	done := make(chan struct{})
	go func() {
		mgr.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop() timed out — possible deadlock")
	}
}

// TestReplicationManager_RepairReportEchoesDispatch verifies that a repair
// result names the target and dispatch it answers.
func TestReplicationManager_RepairReportEchoesDispatch(t *testing.T) {
	meta := newRecordingMeta()
	mgr, ds := makeManagerWith(t, meta)
	writeChunk(t, ds, mgr_chunkId, []byte("payload 0123456789ab"))
	fake, addr := startFakePeer(t)

	require.True(t, mgr.EnqueueRepair(replication.RepairJob{
		JobID: "job-1", ChunkID: mgr_chunkId, Target: addr, TargetNodeID: "node-t", DispatchToken: 4,
	}))

	select {
	case rep := <-meta.repairs:
		assert.Equal(t, "job-1", rep.JobId)
		assert.True(t, rep.JobSucceed)
		assert.Equal(t, "node-t", rep.TargetNodeId)
		assert.Equal(t, uint64(4), rep.DispatchToken)
		assert.Equal(t, "test-node", rep.NodeId)
	case <-time.After(5 * time.Second):
		t.Fatal("no repair report")
	}
	assert.Equal(t, []byte("payload 0123456789ab"), fake.received[mgr_chunkId])
}

// TestReplicationManager_CorruptSourceIsQuarantinedAndReported verifies that
// a repair whose local copy fails verification takes it out of service, so
// it is never picked as a repair source again.
func TestReplicationManager_CorruptSourceIsQuarantinedAndReported(t *testing.T) {
	meta := newRecordingMeta()
	mgr, ds := makeManagerWith(t, meta)
	payload := make([]byte, 64*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	writeChunk(t, ds, mgr_chunkId, payload)
	path, err := ds.PathForChunk(mgr_chunkId)
	require.NoError(t, err)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	raw[len(raw)/2] ^= 0xFF
	require.NoError(t, os.WriteFile(path, raw, 0o644))
	_, addr := startFakePeer(t)

	require.True(t, mgr.EnqueueRepair(replication.RepairJob{JobID: "job-1", ChunkID: mgr_chunkId, Target: addr}))

	select {
	case got := <-meta.corruptions:
		assert.Equal(t, mgr_chunkId, got.ChunkId)
		assert.Equal(t, "test-node", got.ReporterId)
	case <-time.After(5 * time.Second):
		t.Fatal("the corrupt source was not reported")
	}
	select {
	case rep := <-meta.repairs:
		assert.False(t, rep.JobSucceed)
	case <-time.After(10 * time.Second):
		t.Fatal("no repair report")
	}
	assert.False(t, ds.Exists(mgr_chunkId), "the corrupt copy is quarantined")
}
