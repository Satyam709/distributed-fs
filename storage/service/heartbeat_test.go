package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/replication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockNodeInfo struct {
	freeSpace  uint64
	nodeID     string
	chunkCount uint32
	location   topology.Location

	mu     sync.Mutex
	chunks []string
	// onList, if set, runs while the chunk list is being taken.
	onList func()
}

func (m *mockNodeInfo) GetFreeSpace() uint64           { return m.freeSpace }
func (m *mockNodeInfo) GetNodeID() string              { return m.nodeID }
func (m *mockNodeInfo) GetChunkCount() uint32          { return m.chunkCount }
func (m *mockNodeInfo) GetGrpcAddr() string            { return ":4000" }
func (m *mockNodeInfo) GetLocation() topology.Location { return m.location }
func (m *mockNodeInfo) GetChunkList() ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.onList != nil {
		m.onList()
	}
	if m.chunks == nil {
		return []string{"c1"}, nil
	}
	return append([]string(nil), m.chunks...), nil
}

type mockReplicator struct {
	mu          sync.Mutex
	enqueued    []replication.RepairJob
	shouldFail  bool
	failCounter int
}

func (m *mockReplicator) EnqueueRepair(job replication.RepairJob) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.shouldFail && m.failCounter > 0 {
		m.failCounter--
		return false
	}
	m.enqueued = append(m.enqueued, job)
	return true
}

// mockMetadataClient records every request. heartbeatFunc, if set, answers
// the n-th heartbeat (0-based).
type mockMetadataClient struct {
	metaclient.StorageMetadataClientInterface
	heartbeatFunc func(n int, in *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error)
	reportFunc    func(ctx context.Context, in *pb_meta.ReportRepairResultRequest) (*pb_meta.ReportRepairResultResponse, error)

	mu       sync.Mutex
	requests []*pb_meta.HeartbeatRequest
	reports  []*pb_meta.ReportRepairResultRequest
}

func (m *mockMetadataClient) Heartbeat(ctx context.Context, in *pb_meta.HeartbeatRequest, opts ...grpc.CallOption) (*pb_meta.HeartbeatResponse, error) {
	m.mu.Lock()
	n := len(m.requests)
	m.requests = append(m.requests, in)
	m.mu.Unlock()
	if m.heartbeatFunc != nil {
		return m.heartbeatFunc(n, in)
	}
	return &pb_meta.HeartbeatResponse{}, nil
}

func (m *mockMetadataClient) ReportRepairResult(ctx context.Context, in *pb_meta.ReportRepairResultRequest, opts ...grpc.CallOption) (*pb_meta.ReportRepairResultResponse, error) {
	m.mu.Lock()
	m.reports = append(m.reports, in)
	m.mu.Unlock()
	if m.reportFunc != nil {
		return m.reportFunc(ctx, in)
	}
	return &pb_meta.ReportRepairResultResponse{}, nil
}

func (m *mockMetadataClient) sent() []*pb_meta.HeartbeatRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*pb_meta.HeartbeatRequest(nil), m.requests...)
}

func (m *mockMetadataClient) reported() []*pb_meta.ReportRepairResultRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*pb_meta.ReportRepairResultRequest(nil), m.reports...)
}

type mockNodeRegisterer struct {
	mu            sync.Mutex
	registerCalls int
	registerErr   error
	onRegister    func() // if set, called on each registration
}

func (m *mockNodeRegisterer) RegisterWithMetadata(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registerCalls++
	if m.onRegister != nil {
		m.onRegister()
	}
	return m.registerErr
}

func (m *mockNodeRegisterer) DeregisterFromMetadata(ctx context.Context) error {
	return nil
}

func (m *mockNodeRegisterer) calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registerCalls
}

// mockDeleter stands in for the store: a successful delete reaches the
// journal through the change listener, as DiskStore's does.
type mockDeleter struct {
	journal *Journal
	errs    map[string]error
	delay   time.Duration // per delete, like a slow disk

	mu      sync.Mutex
	deleted []string
}

func (m *mockDeleter) Delete(id string) error {
	time.Sleep(m.delay)
	m.mu.Lock()
	m.deleted = append(m.deleted, id)
	m.mu.Unlock()
	if err := m.errs[id]; err != nil {
		return err
	}
	m.journal.ChunkRemoved(id)
	return nil
}

func (m *mockDeleter) calls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.deleted...)
}

type harness struct {
	client   *mockMetadataClient
	ni       *mockNodeInfo
	rep      *mockReplicator
	reg      *mockNodeRegisterer
	journal  *Journal
	deleter  *mockDeleter
	interval HeartbeatConfig
}

func newHarness() *harness {
	j := NewJournal()
	return &harness{
		client:   &mockMetadataClient{},
		ni:       &mockNodeInfo{nodeID: "test-node", freeSpace: 1000, chunkCount: 10},
		rep:      &mockReplicator{},
		reg:      &mockNodeRegisterer{},
		journal:  j,
		deleter:  &mockDeleter{journal: j},
		interval: HeartbeatConfig{Interval: time.Hour, FullReportInterval: time.Hour},
	}
}

func (h *harness) sender() *HeartbeatSender {
	return NewHeartbeatSender(h.interval, h.client, h.ni, h.rep, h.reg, h.journal, h.deleter)
}

// beats runs n heartbeats synchronously, as the ticker loop would.
func beats(hs *HeartbeatSender, n int) {
	for range n {
		hs.beat(context.Background())
	}
}

func TestNewHeartbeatSender(t *testing.T) {
	sender := newHarness().sender()
	assert.NotNil(t, sender)
	assert.Equal(t, uint64(1000), sender.nodeInfo.GetFreeSpace())
	assert.Equal(t, "test-node", sender.nodeInfo.GetNodeID())
}

func TestHeartbeatSender_StartAndStop(t *testing.T) {
	h := newHarness()
	h.interval.Interval = 10 * time.Millisecond
	sender := h.sender()

	sender.Start(context.Background())
	assert.Eventually(t, func() bool { return len(h.client.sent()) > 0 }, time.Second, 5*time.Millisecond)
	sender.StopAndWait(context.Background())
}

func TestHeartbeatSender_StopBeforeStart(t *testing.T) {
	sender := newHarness().sender()
	assert.NotPanics(t, func() {
		sender.StopAndWait(context.Background())
	})
}

func TestHeartbeatSender_StopIdempotent(t *testing.T) {
	h := newHarness()
	h.interval.Interval = 10 * time.Millisecond
	sender := h.sender()

	sender.Start(context.Background())
	time.Sleep(30 * time.Millisecond)
	sender.StopAndWait(context.Background())
	sender.StopAndWait(context.Background())
}

func TestHeartbeatSender_HeartbeatError(t *testing.T) {
	h := newHarness()
	h.client.heartbeatFunc = func(int, *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		return nil, errors.New("connection refused")
	}
	beats(h.sender(), 2)

	assert.Len(t, h.client.sent(), 2)
	assert.Empty(t, h.rep.enqueued)
	assert.Zero(t, h.reg.calls(), "only NotFound triggers registration")
}

func TestHeartbeatSender_ProcessRepairJobs(t *testing.T) {
	h := newHarness()
	h.client.heartbeatFunc = func(int, *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		return &pb_meta.HeartbeatResponse{
			RepairJobs: []*pb_meta.RepairInstruction{
				{JobId: "job1", ChunkId: "chunk1", SourceAddr: "localhost:8001", TargetNodeId: "n2", TargetAddr: "localhost:8002", DispatchToken: 3},
				{JobId: "job2", ChunkId: "chunk2", SourceAddr: "localhost:8001", TargetAddr: "localhost:8003"},
			},
		}, nil
	}
	beats(h.sender(), 1)

	require.Len(t, h.rep.enqueued, 2)
	assert.Equal(t, replication.RepairJob{
		JobID: "job1", ChunkID: "chunk1", Source: "localhost:8001", Target: "localhost:8002", TargetNodeID: "n2", DispatchToken: 3,
	}, h.rep.enqueued[0])
	assert.Equal(t, "job2", h.rep.enqueued[1].JobID)
	assert.Empty(t, h.client.reported(), "accepted jobs are not reported")
}

func TestHeartbeatSender_RepairJobDroppedIsReported(t *testing.T) {
	h := newHarness()
	h.rep.shouldFail, h.rep.failCounter = true, 1
	h.client.heartbeatFunc = func(int, *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		return &pb_meta.HeartbeatResponse{
			RepairJobs: []*pb_meta.RepairInstruction{{JobId: "job1", ChunkId: "chunk1", TargetNodeId: "n2", DispatchToken: 3}},
		}, nil
	}
	beats(h.sender(), 1)

	assert.Empty(t, h.rep.enqueued)
	reports := h.client.reported()
	require.Len(t, reports, 1, "reported before the beat returns")
	assert.Equal(t, "job1", reports[0].JobId)
	assert.False(t, reports[0].JobSucceed)
	assert.Equal(t, "test-node", reports[0].NodeId)
	assert.Equal(t, "n2", reports[0].TargetNodeId, "the report names the dispatch it answers")
	assert.Equal(t, uint64(3), reports[0].DispatchToken)
}

func TestHeartbeatSender_DroppedJobReportsAreSequentialAndCapped(t *testing.T) {
	h := newHarness()
	const jobs = maxDroppedJobReports + 8
	h.rep.shouldFail, h.rep.failCounter = true, jobs
	var instructions []*pb_meta.RepairInstruction
	for i := range jobs {
		instructions = append(instructions, &pb_meta.RepairInstruction{JobId: fmt.Sprintf("job%d", i)})
	}
	h.client.heartbeatFunc = func(int, *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		return &pb_meta.HeartbeatResponse{RepairJobs: instructions}, nil
	}
	var mu sync.Mutex
	inFlight, maxInFlight := 0, 0
	h.client.reportFunc = func(ctx context.Context, _ *pb_meta.ReportRepairResultRequest) (*pb_meta.ReportRepairResultResponse, error) {
		deadline, ok := ctx.Deadline()
		assert.True(t, ok, "each report has its own timeout")
		assert.LessOrEqual(t, time.Until(deadline), droppedJobReportTimeout)
		mu.Lock()
		inFlight++
		maxInFlight = max(maxInFlight, inFlight)
		mu.Unlock()
		time.Sleep(time.Millisecond)
		mu.Lock()
		inFlight--
		mu.Unlock()
		return &pb_meta.ReportRepairResultResponse{}, nil
	}
	beats(h.sender(), 1)

	reports := h.client.reported()
	require.Len(t, reports, maxDroppedJobReports, "the rest are left to metadata's job timeout")
	assert.Equal(t, "job0", reports[0].JobId)
	assert.Equal(t, 1, maxInFlight, "reports are sent one at a time")
}

func TestHeartbeatSender_HeartbeatNotFoundTriggersRegister(t *testing.T) {
	h := newHarness()
	h.client.heartbeatFunc = func(n int, _ *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		if n == 1 {
			return nil, status.Error(codes.NotFound, "node not registered")
		}
		return &pb_meta.HeartbeatResponse{}, nil
	}
	beats(h.sender(), 3)

	assert.Equal(t, 1, h.reg.calls())
	sent := h.client.sent()
	require.Len(t, sent, 3)
	assert.True(t, sent[0].FullReport, "first beat")
	assert.False(t, sent[1].FullReport)
	assert.True(t, sent[2].FullReport, "first beat after re-registration")
}

func TestHeartbeatSender_NodeInfoInterface(t *testing.T) {
	var _ NodeInfo = &mockNodeInfo{}
}

func TestHeartbeat_SendsIncrementalAndPeriodicFull(t *testing.T) {
	h := newHarness()
	h.interval = HeartbeatConfig{Interval: 10 * time.Millisecond, FullReportInterval: 50 * time.Millisecond}
	sender := h.sender()
	h.journal.ChunkAdded("c1")

	sender.Start(context.Background())
	defer sender.StopAndWait(context.Background())

	var sawFull, sawAdded, sawPeriodicFull bool
	assert.Eventually(t, func() bool {
		for i, req := range h.client.sent() {
			sawFull = sawFull || req.FullReport
			sawPeriodicFull = sawPeriodicFull || (i > 0 && req.FullReport)
			if len(req.AddedChunkIds) == 1 && req.AddedChunkIds[0] == "c1" {
				sawAdded = true
			}
		}
		return sawFull && sawAdded && sawPeriodicFull
	}, 200*time.Millisecond, 5*time.Millisecond)

	incremental := 0
	for _, req := range h.client.sent() {
		if !req.FullReport {
			incremental++
			assert.Empty(t, req.AllChunkIds)
		}
	}
	assert.Positive(t, incremental, "beats between full reports are incremental")
}

func TestHeartbeat_FullReportCarriesSnapshotAndTime(t *testing.T) {
	h := newHarness()
	h.ni.chunks = []string{"a", "b"}
	before := time.Now().UnixMilli()
	beats(h.sender(), 2)
	after := time.Now().UnixMilli()

	sent := h.client.sent()
	require.Len(t, sent, 2)
	assert.True(t, sent[0].FullReport)
	assert.Equal(t, []string{"a", "b"}, sent[0].AllChunkIds)
	assert.GreaterOrEqual(t, sent[0].ReportTimeUnixMs, before)
	assert.LessOrEqual(t, sent[0].ReportTimeUnixMs, after)
	assert.False(t, sent[1].FullReport)
	assert.Zero(t, sent[1].ReportTimeUnixMs)
}

func TestHeartbeat_ChangesDuringSnapshotAreNotLost(t *testing.T) {
	h := newHarness()
	h.journal.ChunkAdded("early")
	h.ni.chunks = []string{"early"}
	// A commit and a delete land while the snapshot is being taken, after
	// the journal was drained for this beat.
	h.ni.onList = func() {
		h.journal.ChunkAdded("late")
		h.journal.ChunkRemoved("gone")
		h.ni.onList = nil
	}
	beats(h.sender(), 2)

	sent := h.client.sent()
	require.Len(t, sent, 2)
	assert.True(t, sent[0].FullReport)
	assert.Equal(t, []string{"early"}, sent[0].AddedChunkIds, "drained deltas ride along with the full report")
	assert.Equal(t, []string{"late"}, sent[1].AddedChunkIds, "a change after the drain reaches metadata on the next beat")
	assert.Equal(t, []string{"gone"}, sent[1].RemovedChunkIds)
}

func TestHeartbeat_RestoresDeltasOnFailure(t *testing.T) {
	h := newHarness()
	h.client.heartbeatFunc = func(n int, _ *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		if n == 0 {
			return nil, status.Error(codes.Unavailable, "no leader")
		}
		return &pb_meta.HeartbeatResponse{}, nil
	}
	h.journal.ChunkAdded("c1")
	h.journal.ChunkRemoved("c2")
	beats(h.sender(), 2)

	sent := h.client.sent()
	require.Len(t, sent, 2)
	assert.Equal(t, []string{"c1"}, sent[0].AddedChunkIds)
	assert.Equal(t, []string{"c1"}, sent[1].AddedChunkIds, "re-sent after the failure")
	assert.Equal(t, []string{"c2"}, sent[1].RemovedChunkIds)
	assert.True(t, sent[1].FullReport, "the failed full report is retried")
}

func TestHeartbeat_ExecutesDeletes(t *testing.T) {
	h := newHarness()
	h.client.heartbeatFunc = func(n int, _ *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		if n == 0 {
			return &pb_meta.HeartbeatResponse{DeleteChunkIds: []string{"c1"}}, nil
		}
		return &pb_meta.HeartbeatResponse{}, nil
	}
	beats(h.sender(), 2)

	assert.Equal(t, []string{"c1"}, h.deleter.calls())
	sent := h.client.sent()
	require.Len(t, sent, 2)
	assert.Equal(t, []string{"c1"}, sent[1].RemovedChunkIds)
}

func TestHeartbeat_DeleteOfMissingChunkIsReportedRemoved(t *testing.T) {
	h := newHarness()
	h.deleter.errs = map[string]error{
		"missing": fmt.Errorf("wrapped: %w", dfserrors.ErrChunkNotFound),
	}
	h.client.heartbeatFunc = func(n int, _ *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		if n == 0 {
			return &pb_meta.HeartbeatResponse{DeleteChunkIds: []string{"missing"}}, nil
		}
		return &pb_meta.HeartbeatResponse{}, nil
	}
	beats(h.sender(), 2)

	assert.Equal(t, []string{"missing"}, h.client.sent()[1].RemovedChunkIds, "ChunkNotFound counts as deleted")
}

func TestHeartbeat_DeleteFailuresAreLeftForLaterInstruction(t *testing.T) {
	h := newHarness()
	h.deleter.errs = map[string]error{
		"busy":   dfserrors.ErrCommitInProgress,
		"broken": errors.New("disk on fire"),
	}
	h.client.heartbeatFunc = func(n int, _ *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		if n == 0 {
			return &pb_meta.HeartbeatResponse{DeleteChunkIds: []string{"busy", "broken", "ok"}}, nil
		}
		return &pb_meta.HeartbeatResponse{}, nil
	}
	beats(h.sender(), 2)

	assert.Equal(t, []string{"busy", "broken", "ok"}, h.deleter.calls())
	assert.Equal(t, []string{"ok"}, h.client.sent()[1].RemovedChunkIds,
		"a chunk that is still stored is not reported removed")
}

func TestHeartbeat_RequestFullReport(t *testing.T) {
	h := newHarness()
	h.client.heartbeatFunc = func(n int, _ *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		return &pb_meta.HeartbeatResponse{RequestFullReport: n == 1}, nil
	}
	beats(h.sender(), 4)

	sent := h.client.sent()
	require.Len(t, sent, 4)
	assert.True(t, sent[0].FullReport, "first beat")
	assert.False(t, sent[1].FullReport)
	assert.True(t, sent[2].FullReport, "requested by the previous response")
	assert.False(t, sent[3].FullReport, "a request is answered once")
}

func TestHeartbeat_DeletesStopAtBeatBudget(t *testing.T) {
	h := newHarness()
	h.interval.Interval = 60 * time.Millisecond
	h.deleter.delay = 20 * time.Millisecond
	ids := make([]string, 10)
	for i := range ids {
		ids[i] = fmt.Sprintf("c%02d", i)
	}
	// Like metadata, re-send every deletion not yet carried out.
	h.client.heartbeatFunc = func(int, *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		done := make(map[string]bool)
		for _, id := range h.deleter.calls() {
			done[id] = true
		}
		var left []string
		for _, id := range ids {
			if !done[id] {
				left = append(left, id)
			}
		}
		return &pb_meta.HeartbeatResponse{DeleteChunkIds: left}, nil
	}
	hs := h.sender()

	start := time.Now()
	beats(hs, 1)
	assert.Less(t, time.Since(start), h.interval.Interval+2*h.deleter.delay+100*time.Millisecond,
		"a beat's deletes stop once its Interval budget is spent")
	first := len(h.deleter.calls())
	assert.Positive(t, first)
	assert.Less(t, first, len(ids), "the remaining deletes are left for later beats")

	beats(hs, len(ids))
	assert.ElementsMatch(t, ids, h.deleter.calls(), "later beats carry out the rest, each once")
}

func TestHeartbeat_DroppedJobReportsShareBeatBudget(t *testing.T) {
	h := newHarness()
	h.interval.Interval = 50 * time.Millisecond
	h.rep.shouldFail, h.rep.failCounter = true, 10
	var instructions []*pb_meta.RepairInstruction
	for i := range 10 {
		instructions = append(instructions, &pb_meta.RepairInstruction{JobId: fmt.Sprintf("job%d", i)})
	}
	h.client.heartbeatFunc = func(int, *pb_meta.HeartbeatRequest) (*pb_meta.HeartbeatResponse, error) {
		return &pb_meta.HeartbeatResponse{RepairJobs: instructions}, nil
	}
	// A metadata that never answers.
	h.client.reportFunc = func(ctx context.Context, _ *pb_meta.ReportRepairResultRequest) (*pb_meta.ReportRepairResultResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	start := time.Now()
	beats(h.sender(), 1)

	assert.Less(t, time.Since(start), h.interval.Interval+150*time.Millisecond,
		"all reports together stay within the beat's budget")
	assert.Len(t, h.client.reported(), 1, "once the budget is spent no further report is attempted")
}

func TestHeartbeat_JournalOverflowForcesFullReport(t *testing.T) {
	h := newHarness()
	h.journal.limit = 1
	hs := h.sender()
	beats(hs, 1) // the first beat's full report
	h.journal.ChunkAdded("c1")
	h.journal.ChunkAdded("c2") // overflows: both are discarded
	beats(hs, 1)

	sent := h.client.sent()
	require.Len(t, sent, 2)
	assert.Empty(t, sent[1].AddedChunkIds)
	assert.True(t, sent[1].FullReport, "the full report stands in for the discarded changes")
}

func TestHeartbeatRPCTimeout(t *testing.T) {
	assert.Equal(t, 2*time.Second, heartbeatRPCTimeout(200*time.Millisecond), "a short interval gets the 2s floor")
	assert.Equal(t, 3*time.Second, heartbeatRPCTimeout(3*time.Second), "the default interval: one interval, unchanged")
	assert.Equal(t, 10*time.Second, heartbeatRPCTimeout(30*time.Second), "capped at 10s")
	assert.Equal(t, 10*time.Second, heartbeatRPCTimeout(time.Minute), "capped at 10s")
}

// TestHeartbeatSender_RetriesFailedStartupRegistration is the regression
// test for a restarted storage node that metadata kept at its old address
// (chaos mixed, seed 1): its registration at startup failed, and as
// metadata knew its ID, its heartbeats succeeded and never prompted
// another, so repairs were sent to the dead address for good.
func TestHeartbeatSender_RetriesFailedStartupRegistration(t *testing.T) {
	h := newHarness()
	h.reg.registerErr = errors.New("leader unreachable")
	var sentBefore []int // heartbeats sent when each registration ran
	h.reg.onRegister = func() { sentBefore = append(sentBefore, len(h.client.sent())) }
	hs := h.sender()
	hs.RegisterPending()

	beats(hs, 2)
	assert.Equal(t, 2, h.reg.calls(), "each beat retries the registration")
	assert.Len(t, h.client.sent(), 2, "heartbeats still go out meanwhile")
	assert.Equal(t, []int{1, 2}, sentBefore, "each registration runs after its beat's heartbeat")

	h.reg.mu.Lock()
	h.reg.registerErr = nil
	h.reg.mu.Unlock()
	beats(hs, 3)
	assert.Equal(t, 3, h.reg.calls(), "registered once, then never again")
	assert.Len(t, h.client.sent(), 5)

	// A node registered at startup does not register on its beats.
	h2 := newHarness()
	beats(h2.sender(), 3)
	assert.Zero(t, h2.reg.calls())
}
