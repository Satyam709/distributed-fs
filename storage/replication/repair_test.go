package replication_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/pipeline"
	"github.com/satyam709/distributed-fs/storage/replication"
	"github.com/satyam709/distributed-fs/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const mgr_chunkId = "deadbeef0123456789ab"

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

func discardLogger() *logging.CLogger {
	return &logging.CLogger{Logger: slog.New(slog.DiscardHandler)}
}

// newDiskStore returns a DiskStore rooted in a fresh temp dir.
func newDiskStore(t *testing.T) store.Store {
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
	return ds
}

// makeManagerWith returns a started ReplicationManager over a real
// DiskStore, reporting to client.
func makeManagerWith(t *testing.T, client metaclient.StorageMetadataClientInterface) (*replication.ReplicationManager, store.Store) {
	t.Helper()
	ds := newDiskStore(t)
	dialer := replication.NewPeerDialer(grpc.WithTransportCredentials(insecure.NewCredentials()))
	mgr := replication.NewReplicationManager(dialer, ds, client, "test-node")
	mgr.Start()
	t.Cleanup(mgr.Stop)
	t.Cleanup(dialer.CloseAll)
	return mgr, ds
}

// writeChunk writes a chunk directly to the store for use as a repair source.
func writeChunk(t *testing.T, s store.Store, chunkId string, payload []byte) {
	t.Helper()
	require.NoError(t, s.Write(chunkId, payload))
}

// stageServer serves WriteChunk with a pipeline Stage.
type stageServer struct {
	pb_storage.UnimplementedStorageServiceServer
	stage *pipeline.Stage
}

func (s *stageServer) WriteChunk(stream grpc.BidiStreamingServer[pb_storage.WritePacket, pb_storage.WriteAck]) error {
	return s.stage.Serve(stream)
}

// repairTarget is a storage node serving WriteChunk over a real store.
type repairTarget struct {
	id    string
	addr  string
	store store.Store
}

// startTarget runs a Stage with node ID id behind a gRPC server on
// 127.0.0.1:0.
func startTarget(t *testing.T, id string) *repairTarget {
	t.Helper()
	ds := newDiskStore(t)
	dialer := replication.NewPeerDialer()
	t.Cleanup(dialer.CloseAll)
	stage := pipeline.NewStage(pipeline.StageConfig{NodeID: id, AckTimeout: 5 * time.Second},
		ds, dialer, pipeline.NewRegistry(), discardLogger())

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	pb_storage.RegisterStorageServiceServer(srv, &stageServer{stage: stage})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return &repairTarget{id: id, addr: lis.Addr().String(), store: ds}
}

// job returns a repair job copying chunkId to t.
func (t *repairTarget) job(chunkId string) replication.RepairJob {
	return replication.RepairJob{
		JobID: "job-1", ChunkID: chunkId, Target: t.addr, TargetNodeID: t.id, DispatchToken: 4,
	}
}

func testPayload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i % 251)
	}
	return b
}

func waitRepair(t *testing.T, meta *recordingMeta) *pb_meta.ReportRepairResultRequest {
	t.Helper()
	select {
	case rep := <-meta.repairs:
		return rep
	case <-time.After(15 * time.Second):
		t.Fatal("no repair report")
		return nil
	}
}

// requireStored asserts that s holds chunkId with exactly payload, verified
// against its recorded SHA-256.
func requireStored(t *testing.T, s store.Store, chunkId string, payload []byte) {
	t.Helper()
	want := sha256.Sum256(payload)
	sum, err := s.Verify(chunkId)
	require.NoError(t, err)
	assert.Equal(t, want[:], sum)
	got, err := s.Read(chunkId)
	require.NoError(t, err)
	assert.Equal(t, len(payload), len(got))
	assert.Equal(t, payload, got)
}

// TestRepair_CopiesAndReportsWithToken repairs a multi-packet chunk over
// WriteChunk and reports success with the job's target and dispatch token.
func TestRepair_CopiesAndReportsWithToken(t *testing.T) {
	meta := newRecordingMeta()
	mgr, ds := makeManagerWith(t, meta)
	payload := testPayload(3*64*1024 + 123)
	writeChunk(t, ds, mgr_chunkId, payload)
	target := startTarget(t, "node-t")

	require.True(t, mgr.EnqueueRepair(target.job(mgr_chunkId)))

	rep := waitRepair(t, meta)
	assert.Equal(t, "job-1", rep.JobId)
	assert.True(t, rep.JobSucceed, rep.Error)
	assert.Empty(t, rep.Error)
	assert.Equal(t, "node-t", rep.TargetNodeId)
	assert.Equal(t, uint64(4), rep.DispatchToken)
	assert.Equal(t, "test-node", rep.NodeId)
	requireStored(t, target.store, mgr_chunkId, payload)
}

// TestRepair_CorruptSourceQuarantinedNotSent verifies that a repair whose
// local copy fails verification never commits it on the target, takes the
// copy out of service, reports it and fails the job without retrying.
func TestRepair_CorruptSourceQuarantinedNotSent(t *testing.T) {
	meta := newRecordingMeta()
	mgr, ds := makeManagerWith(t, meta)
	writeChunk(t, ds, mgr_chunkId, testPayload(3*64*1024))
	path, err := ds.PathForChunk(mgr_chunkId)
	require.NoError(t, err)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	raw[64*1024+100] ^= 0xFF // block 1: block 0 is sent before the corruption is found
	require.NoError(t, os.WriteFile(path, raw, 0o644))
	target := startTarget(t, "node-t")

	require.True(t, mgr.EnqueueRepair(target.job(mgr_chunkId)))

	select {
	case got := <-meta.corruptions:
		assert.Equal(t, mgr_chunkId, got.ChunkId)
		assert.Equal(t, "test-node", got.ReporterId)
	case <-time.After(5 * time.Second):
		t.Fatal("the corrupt source was not reported")
	}
	rep := waitRepair(t, meta)
	assert.False(t, rep.JobSucceed)
	assert.Equal(t, "node-t", rep.TargetNodeId)
	assert.Equal(t, uint64(4), rep.DispatchToken)
	assert.Contains(t, rep.Error, "corrupt")
	assert.NotContains(t, rep.Error, "retry attempts exhausted", "a corrupt source is not retried")

	assert.False(t, ds.Exists(mgr_chunkId), "the corrupt copy is quarantined")
	assert.False(t, target.store.Exists(mgr_chunkId), "the target never stores the chunk")
}

// TestRepair_EmptyChunk repairs a zero-byte chunk.
func TestRepair_EmptyChunk(t *testing.T) {
	meta := newRecordingMeta()
	mgr, ds := makeManagerWith(t, meta)
	writeChunk(t, ds, mgr_chunkId, []byte{})
	target := startTarget(t, "node-t")

	require.True(t, mgr.EnqueueRepair(target.job(mgr_chunkId)))

	rep := waitRepair(t, meta)
	assert.True(t, rep.JobSucceed, rep.Error)
	requireStored(t, target.store, mgr_chunkId, []byte{})
}

// TestRepair_TargetConflictFails verifies that a target already holding
// other bytes under the chunk ID fails the repair and keeps its bytes.
func TestRepair_TargetConflictFails(t *testing.T) {
	meta := newRecordingMeta()
	mgr, ds := makeManagerWith(t, meta)
	writeChunk(t, ds, mgr_chunkId, testPayload(1000))
	target := startTarget(t, "node-t")
	other := []byte("other bytes 0123456789")
	writeChunk(t, target.store, mgr_chunkId, other)

	require.True(t, mgr.EnqueueRepair(target.job(mgr_chunkId)))

	rep := waitRepair(t, meta)
	assert.False(t, rep.JobSucceed)
	assert.Contains(t, rep.Error, "CONFLICT")
	assert.Equal(t, "node-t", rep.TargetNodeId)
	assert.Equal(t, uint64(4), rep.DispatchToken)
	requireStored(t, target.store, mgr_chunkId, other)
}

// TestReplicationManager_EnqueueRepair_NonBlocking verifies that EnqueueRepair
// returns immediately (true) and a second call when queue is stuffed returns false.
func TestReplicationManager_EnqueueRepair_NonBlocking(t *testing.T) {
	ds := newDiskStore(t)

	// Create a manager but DON'T call Start() so workers don't drain the queue.
	dialer := replication.NewPeerDialer(grpc.WithTransportCredentials(insecure.NewCredentials()))
	mgr := replication.NewReplicationManager(dialer, ds, &metaclient.MockMetaForNode{}, "test-node")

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
	target := startTarget(t, "node-t")
	mgr, ds := makeManagerWith(t, &metaclient.MockMetaForNode{})
	writeChunk(t, ds, mgr_chunkId, []byte("payload 0123456789ab"))
	_ = mgr.EnqueueRepair(target.job(mgr_chunkId))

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

// flakyMeta fails the first failures repair reports with code, then
// records them like recordingMeta.
type flakyMeta struct {
	*recordingMeta
	code     codes.Code
	mu       sync.Mutex
	failures int
	calls    int
}

func (m *flakyMeta) ReportRepairResult(ctx context.Context, in *pb_meta.ReportRepairResultRequest, opts ...grpc.CallOption) (*pb_meta.ReportRepairResultResponse, error) {
	m.mu.Lock()
	m.calls++
	fail := m.calls <= m.failures
	m.mu.Unlock()
	if fail {
		return nil, status.Error(m.code, "metadata leader unavailable")
	}
	return m.recordingMeta.ReportRepairResult(ctx, in, opts...)
}

func (m *flakyMeta) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// TestRepair_ReportRetriedUntilRecorded is the regression test for a repair
// job left in-progress past the convergence deadline (chaos mixed, seed 5):
// its source sent its one report while the metadata leader was down, and
// nothing else ever closed the job until the scheduler's 2 min job
// timeout. A report that fails transiently is now retried until recorded.
func TestRepair_ReportRetriedUntilRecorded(t *testing.T) {
	meta := &flakyMeta{recordingMeta: newRecordingMeta(), code: codes.Unavailable, failures: 3}
	mgr, ds := makeManagerWith(t, meta)
	writeChunk(t, ds, mgr_chunkId, testPayload(64*1024))
	target := startTarget(t, "node-t")

	require.True(t, mgr.EnqueueRepair(target.job(mgr_chunkId)))
	rep := waitRepair(t, meta.recordingMeta)
	assert.True(t, rep.JobSucceed, rep.Error)
	assert.Equal(t, 4, meta.callCount(), "three failed attempts, then the recorded one")
}

// TestRepair_ReportNotRetriedForUnknownJob: metadata no longer knowing the
// job ends the retries.
func TestRepair_ReportNotRetriedForUnknownJob(t *testing.T) {
	meta := &flakyMeta{recordingMeta: newRecordingMeta(), code: codes.NotFound, failures: 100}
	mgr, ds := makeManagerWith(t, meta)
	writeChunk(t, ds, mgr_chunkId, testPayload(64*1024))
	target := startTarget(t, "node-t")

	require.True(t, mgr.EnqueueRepair(target.job(mgr_chunkId)))
	require.Eventually(t, func() bool { return meta.callCount() >= 1 }, 15*time.Second, 10*time.Millisecond)
	time.Sleep(time.Second) // longer than the first backoff
	assert.Equal(t, 1, meta.callCount())
}

// staleDispatchMeta records repair reports, except that it answers every
// report of dispatch stale with Unavailable, as a metadata leader that is
// down would.
type staleDispatchMeta struct {
	*recordingMeta
	stale uint64
	mu    sync.Mutex
	tries int // reports of the stale dispatch
}

func (m *staleDispatchMeta) ReportRepairResult(ctx context.Context, in *pb_meta.ReportRepairResultRequest, opts ...grpc.CallOption) (*pb_meta.ReportRepairResultResponse, error) {
	if in.DispatchToken == m.stale {
		m.mu.Lock()
		m.tries++
		m.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "metadata leader unavailable")
	}
	return m.recordingMeta.ReportRepairResult(ctx, in, opts...)
}

func (m *staleDispatchMeta) staleTries() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tries
}

// TestRepair_RedispatchDuringPendingReportRuns: the in-flight slot of a
// chunk and target covers the copy, not the report retries after it (up
// to a minute). A newer dispatch of the same chunk to the same target,
// sent while an older one's report is still being retried, is executed
// and reported, not dropped as a duplicate.
func TestRepair_RedispatchDuringPendingReportRuns(t *testing.T) {
	meta := &staleDispatchMeta{recordingMeta: newRecordingMeta(), stale: 4}
	mgr, ds := makeManagerWith(t, meta)
	writeChunk(t, ds, mgr_chunkId, testPayload(64*1024))
	target := startTarget(t, "node-t")

	first := target.job(mgr_chunkId) // dispatch 4
	require.True(t, mgr.EnqueueRepair(first))
	require.Eventually(t, func() bool { return meta.staleTries() >= 1 }, 15*time.Second, 10*time.Millisecond,
		"the first dispatch is copied and its report is being retried")

	again := first
	again.DispatchToken = 5
	require.True(t, mgr.EnqueueRepair(again))
	rep := waitRepair(t, meta.recordingMeta)
	assert.Equal(t, uint64(5), rep.DispatchToken)
	assert.True(t, rep.JobSucceed, rep.Error)
}
