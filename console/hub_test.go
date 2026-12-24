package console

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
)

// pollBackend answers ClusterStatus with a new leader on every poll, so
// each poll after the first yields one leader_changed event. While failing
// is set, every poll fails.
type pollBackend struct {
	fakeBackend
	polls   atomic.Int64
	failing atomic.Bool
}

func (p *pollBackend) ClusterStatus(context.Context) (*pb_meta.ClusterStatusResponse, error) {
	if p.failing.Load() {
		return nil, status.Error(codes.Unavailable, "metadata down")
	}
	n := p.polls.Add(1)
	return &pb_meta.ClusterStatusResponse{
		Raft:        &pb_meta.RaftStatus{LeaderId: fmt.Sprintf("m%d", n), Term: uint64(n)},
		ChunkHealth: &pb_meta.ChunkHealth{},
	}, nil
}

func (p *pollBackend) ListRepairJobs(context.Context, string, int32) (*pb_meta.ListRepairJobsResponse, error) {
	return &pb_meta.ListRepairJobsResponse{}, nil
}

func testLogger() *logging.CLogger { return logging.NewCLogger() }

func TestHub_SlowSubscriberDropped(t *testing.T) {
	b := &pollBackend{}
	h := NewHub(b, time.Millisecond, testLogger())

	// Subscribe before the first poll so the subscriber sees every event,
	// then never read.
	_, ch, cancel := h.Subscribe()
	defer cancel()

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan struct{})
	go func() {
		h.Run(ctx)
		close(done)
	}()

	// The first poll publishes one cluster event; each later poll changes
	// the leader, so it publishes leader_changed and cluster. 33 polls give
	// 65 events, one more than the buffer holds. polls counts ClusterStatus
	// calls, which come before a poll publishes; polls run one after
	// another, so the 34th call means the 33rd poll has published.
	require.Eventually(t, func() bool { return b.polls.Load() >= 34 }, 10*time.Second, time.Millisecond)

	got := 0
	timeout := time.After(10 * time.Second)
drain:
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				break drain
			}
			got++
		case <-timeout:
			t.Fatalf("channel not closed after %d events", got)
		}
	}
	require.Equal(t, subscriberBuffer, got, "the buffered events, then the channel is closed")

	// The poll loop keeps running after the drop.
	after := b.polls.Load()
	require.Eventually(t, func() bool { return b.polls.Load() >= after+10 }, 10*time.Second, time.Millisecond)

	// A new subscriber gets a fresh snapshot.
	s, ch2, cancel2 := h.Subscribe()
	defer cancel2()
	require.NotNil(t, s)
	require.NotEmpty(t, s.Cluster.GetRaft().GetLeaderId())
	select {
	case ev, ok := <-ch2:
		require.True(t, ok)
		require.Equal(t, "leader_changed", ev.Type)
	case <-time.After(10 * time.Second):
		t.Fatal("no event for the new subscriber")
	}

	stop()
	<-done
}

func TestHub_BackendUnavailableOnce(t *testing.T) {
	b := &pollBackend{}
	h := NewHub(b, time.Hour, testLogger())
	_, ch, cancel := h.Subscribe()
	defer cancel()
	ctx := context.Background()

	h.poll(ctx) // baseline: no diff events
	b.failing.Store(true)
	h.poll(ctx)
	h.poll(ctx)
	h.poll(ctx)
	b.failing.Store(false)
	h.poll(ctx)

	var types []string
	for len(ch) > 0 {
		types = append(types, (<-ch).Type)
	}
	require.Equal(t, []string{
		"cluster", // the baseline differs from no snapshot
		"backend_unavailable", "backend_recovered", "leader_changed",
		"cluster", // the recovered poll changed the leader
	}, types)
}

func TestHub_CancelClosesChannel(t *testing.T) {
	h := NewHub(&pollBackend{}, time.Hour, testLogger())
	_, ch, cancel := h.Subscribe()
	cancel()
	cancel() // idempotent
	_, ok := <-ch
	require.False(t, ok)
	h.poll(context.Background()) // publishing to no subscribers is fine
}

// sseFrame is one server-sent event read off the wire.
type sseFrame struct {
	event string
	data  string
}

// readFrame reads the next event frame, skipping comment lines.
func readFrame(r *bufio.Reader) (sseFrame, error) {
	var f sseFrame
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return f, err
		}
		line = strings.TrimRight(line, "\n")
		switch {
		case line == "":
			if f.event != "" || f.data != "" {
				return f, nil
			}
		case strings.HasPrefix(line, ":"):
		case strings.HasPrefix(line, "event: "):
			f.event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			f.data += strings.TrimPrefix(line, "data: ")
		}
	}
}

func TestSSE_FirstFrameIsSnapshot(t *testing.T) {
	b := &pollBackend{}
	hub := NewHub(b, time.Hour, testLogger())
	hub.poll(context.Background())

	h := NewServer(testConfig(t), b, nil, nil, WithHub(hub))
	c := sessionCookie(t, login(t, h, "secret"))
	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/events", nil)
	require.NoError(t, err)
	req.AddCookie(c)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	require.Equal(t, "no-cache", resp.Header.Get("Cache-Control"))

	r := bufio.NewReader(resp.Body)
	f, err := readFrame(r)
	require.NoError(t, err)
	require.Equal(t, "snapshot", f.event)
	var s struct {
		Cluster struct {
			Raft struct {
				LeaderID string `json:"leader_id"`
				Term     string `json:"term"`
			} `json:"raft"`
			StorageNodes []any `json:"storage_nodes"`
		} `json:"cluster"`
		Repairs []any `json:"repairs"`
	}
	require.NoError(t, json.Unmarshal([]byte(f.data), &s), f.data)
	require.Equal(t, "m1", s.Cluster.Raft.LeaderID)
	require.Equal(t, "1", s.Cluster.Raft.Term, "protojson encodes uint64 as a string")
	require.NotNil(t, s.Cluster.StorageNodes, "unpopulated fields are emitted")
	require.NotNil(t, s.Repairs)

	// A later poll arrives as its own event frame.
	hub.poll(context.Background())
	f, err = readFrame(r)
	require.NoError(t, err)
	require.Equal(t, "leader_changed", f.event)
	var ev Event
	require.NoError(t, json.Unmarshal([]byte(f.data), &ev))
	require.Equal(t, "leader_changed", ev.Type)
	require.Equal(t, "m1", ev.Data["from"])
	require.Equal(t, "m2", ev.Data["to"])
}

func TestSSE_EndsWhenSubscriberDropped(t *testing.T) {
	b := &pollBackend{}
	hub := NewHub(b, time.Hour, testLogger())
	hub.poll(context.Background())

	h := NewServer(testConfig(t), b, nil, nil, WithHub(hub))
	c := sessionCookie(t, login(t, h, "secret"))

	// A handler blocked writing to a client that never reads is simulated
	// by a ResponseWriter whose Write blocks until released.
	release := make(chan struct{})
	w := &blockingWriter{header: http.Header{}, release: release}
	req := httptest.NewRequest(http.MethodGet, "/api/events", nil)
	req.AddCookie(c)
	served := make(chan struct{})
	go func() {
		h.ServeHTTP(w, req)
		close(served)
	}()

	// Wait until the handler is stuck on its first write, then overflow
	// its channel.
	require.Eventually(t, func() bool { return w.writes.Load() > 0 }, 5*time.Second, time.Millisecond)
	for range subscriberBuffer + 1 {
		hub.poll(context.Background())
	}
	close(release)

	select {
	case <-served:
	case <-time.After(5 * time.Second):
		t.Fatal("SSE handler did not end after its subscriber was dropped")
	}
}

type blockingWriter struct {
	header  http.Header
	release chan struct{}
	writes  atomic.Int64
}

func (w *blockingWriter) Header() http.Header { return w.header }
func (w *blockingWriter) WriteHeader(int)     {}
func (w *blockingWriter) Flush()              {}
func (w *blockingWriter) Write(p []byte) (int, error) {
	w.writes.Add(1)
	<-w.release
	return len(p), nil
}

func TestSSE_NoHubNotFound(t *testing.T) {
	h, c := loggedIn(t, &fakeBackend{})
	rec := doAPI(t, h, http.MethodGet, "/api/events", c)
	require.Equal(t, http.StatusNotFound, rec.Code)
}

func TestSSE_RequiresSession(t *testing.T) {
	hub := NewHub(&pollBackend{}, time.Hour, testLogger())
	h := NewServer(testConfig(t), &fakeBackend{}, nil, nil, WithHub(hub))
	rec := doAPI(t, h, http.MethodGet, "/api/events", nil)
	require.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestHub_RunExitClosesSubscribers(t *testing.T) {
	h := NewHub(&pollBackend{}, time.Hour, testLogger())
	_, ch, cancel := h.Subscribe()
	defer cancel()

	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		h.Run(ctx)
		close(done)
	}()
	stop()
	<-done

	_, ok := <-ch
	require.False(t, ok, "Run closes open subscribers")
	_, ch2, cancel2 := h.Subscribe()
	defer cancel2()
	_, ok = <-ch2
	require.False(t, ok, "a subscriber after Run returns gets a closed channel")
}

// stateBackend answers each poll with a fresh copy of its current cluster
// status and repair jobs, stamped with a new generated_at_unix_ms, so an
// otherwise unchanged poll differs only in its timestamp. While failing is
// set, every poll fails.
type stateBackend struct {
	fakeBackend
	mu      sync.Mutex
	gen     int64
	state   *pb_meta.ClusterStatusResponse
	repairs []*pb_meta.RepairJobInfo
	failing atomic.Bool
}

func newStateBackend() *stateBackend {
	return &stateBackend{state: &pb_meta.ClusterStatusResponse{
		Raft:         &pb_meta.RaftStatus{LeaderId: "m1", Term: 1},
		StorageNodes: []*pb_meta.StorageNodeStatus{{NodeId: "s1", Status: "alive", LastHeartbeatUnixMs: 1000}},
		ChunkHealth:  &pb_meta.ChunkHealth{},
	}}
}

func (b *stateBackend) update(f func(cs *pb_meta.ClusterStatusResponse, repairs *[]*pb_meta.RepairJobInfo)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	f(b.state, &b.repairs)
}

func (b *stateBackend) ClusterStatus(context.Context) (*pb_meta.ClusterStatusResponse, error) {
	if b.failing.Load() {
		return nil, status.Error(codes.Unavailable, "metadata down")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gen++
	cs := proto.Clone(b.state).(*pb_meta.ClusterStatusResponse)
	cs.GeneratedAtUnixMs = 1_700_000_000_000 + b.gen
	return cs, nil
}

func (b *stateBackend) ListRepairJobs(context.Context, string, int32) (*pb_meta.ListRepairJobsResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	jobs := make([]*pb_meta.RepairJobInfo, len(b.repairs))
	for i, j := range b.repairs {
		jobs[i] = proto.Clone(j).(*pb_meta.RepairJobInfo)
	}
	return &pb_meta.ListRepairJobsResponse{Jobs: jobs}, nil
}

// drainEvents returns every event buffered in ch.
func drainEvents(ch <-chan Event) []Event {
	var evs []Event
	for len(ch) > 0 {
		evs = append(evs, <-ch)
	}
	return evs
}

func TestHub_ClusterFrameOnChange(t *testing.T) {
	b := newStateBackend()
	h := NewHub(b, time.Hour, testLogger())
	_, ch, cancel := h.Subscribe()
	defer cancel()
	ctx := context.Background()

	// The first poll differs from no snapshot at all.
	h.poll(ctx)
	evs := drainEvents(ch)
	require.Equal(t, []string{EventCluster}, eventTypes(evs))
	require.Equal(t, "m1", evs[0].snapshot.Cluster.GetRaft().GetLeaderId())

	// Only generated_at_unix_ms changed: nothing is published.
	h.poll(ctx)
	require.Empty(t, drainEvents(ch))

	// A heartbeat-only change yields no diff event, only a cluster frame.
	b.update(func(cs *pb_meta.ClusterStatusResponse, _ *[]*pb_meta.RepairJobInfo) {
		cs.StorageNodes[0].LastHeartbeatUnixMs = 3000
	})
	h.poll(ctx)
	evs = drainEvents(ch)
	require.Equal(t, []string{EventCluster}, eventTypes(evs))
	require.Equal(t, int64(3000), evs[0].snapshot.Cluster.GetStorageNodes()[0].GetLastHeartbeatUnixMs())

	// A repair job going back from in-progress to pending: no diff event,
	// but the cluster frame carries it.
	b.update(func(_ *pb_meta.ClusterStatusResponse, repairs *[]*pb_meta.RepairJobInfo) {
		*repairs = []*pb_meta.RepairJobInfo{job("j1", "in-progress")}
	})
	h.poll(ctx)
	require.Equal(t, []string{EventRepairStarted, EventCluster}, eventTypes(drainEvents(ch)),
		"diff events come before the cluster frame")
	b.update(func(_ *pb_meta.ClusterStatusResponse, repairs *[]*pb_meta.RepairJobInfo) {
		(*repairs)[0].Status = "pending"
	})
	h.poll(ctx)
	evs = drainEvents(ch)
	require.Equal(t, []string{EventCluster}, eventTypes(evs))
	require.Equal(t, "pending", evs[0].snapshot.Repairs[0].GetStatus())

	// A failed poll publishes no cluster frame; the recovery publishes one
	// only if the state changed meanwhile.
	b.failing.Store(true)
	h.poll(ctx)
	b.failing.Store(false)
	h.poll(ctx)
	require.Equal(t, []string{EventBackendUnavailable, EventBackendRecovered}, eventTypes(drainEvents(ch)))
}

// readSnapshotFrame connects to /api/events and returns the decoded first
// frame and a reader positioned after it.
func readSnapshotFrame(t *testing.T, hub *Hub, b Backend) (map[string]json.RawMessage, *bufio.Reader) {
	t.Helper()
	h := NewServer(testConfig(t), b, nil, nil, WithHub(hub))
	c := sessionCookie(t, login(t, h, "secret"))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/events", nil)
	require.NoError(t, err)
	req.AddCookie(c)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)

	r := bufio.NewReader(resp.Body)
	f, err := readFrame(r)
	require.NoError(t, err)
	require.Equal(t, "snapshot", f.event)
	var m map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(f.data), &m), f.data)
	return m, r
}

func TestSSE_SnapshotBackendAvailable(t *testing.T) {
	t.Run("available", func(t *testing.T) {
		b := newStateBackend()
		hub := NewHub(b, time.Hour, testLogger())
		hub.poll(context.Background())
		m, _ := readSnapshotFrame(t, hub, b)
		require.JSONEq(t, "true", string(m["backend_available"]))
	})
	t.Run("outage after a good poll", func(t *testing.T) {
		b := newStateBackend()
		hub := NewHub(b, time.Hour, testLogger())
		hub.poll(context.Background())
		b.failing.Store(true)
		hub.poll(context.Background())
		m, _ := readSnapshotFrame(t, hub, b)
		require.NotEqual(t, "null", string(m["cluster"]), "the last good cluster is kept")
		require.JSONEq(t, "false", string(m["backend_available"]))
	})
	t.Run("outage before any poll succeeded", func(t *testing.T) {
		b := newStateBackend()
		b.failing.Store(true)
		hub := NewHub(b, time.Hour, testLogger())
		hub.poll(context.Background())
		m, _ := readSnapshotFrame(t, hub, b)
		require.Equal(t, "null", string(m["cluster"]))
		require.JSONEq(t, "false", string(m["backend_available"]))
	})
}

func TestSSE_ClusterFrame(t *testing.T) {
	b := newStateBackend()
	hub := NewHub(b, time.Hour, testLogger())
	hub.poll(context.Background())
	_, r := readSnapshotFrame(t, hub, b)

	b.update(func(cs *pb_meta.ClusterStatusResponse, repairs *[]*pb_meta.RepairJobInfo) {
		cs.StorageNodes[0].LastHeartbeatUnixMs = 5000
		*repairs = []*pb_meta.RepairJobInfo{job("j1", "pending")}
	})
	hub.poll(context.Background())
	f, err := readFrame(r)
	require.NoError(t, err)
	require.Equal(t, "cluster", f.event)
	var got struct {
		Cluster struct {
			StorageNodes []struct {
				LastHeartbeat string `json:"last_heartbeat_unix_ms"`
			} `json:"storage_nodes"`
		} `json:"cluster"`
		Repairs []struct {
			JobID  string `json:"job_id"`
			Status string `json:"status"`
		} `json:"repairs"`
		BackendAvailable *bool `json:"backend_available"`
	}
	require.NoError(t, json.Unmarshal([]byte(f.data), &got), f.data)
	require.Len(t, got.Cluster.StorageNodes, 1)
	require.Equal(t, "5000", got.Cluster.StorageNodes[0].LastHeartbeat, "protojson, as in the snapshot frame")
	require.Len(t, got.Repairs, 1)
	require.Equal(t, "j1", got.Repairs[0].JobID)
	require.Equal(t, "pending", got.Repairs[0].Status)
	require.NotNil(t, got.BackendAvailable)
	require.True(t, *got.BackendAvailable)
}
