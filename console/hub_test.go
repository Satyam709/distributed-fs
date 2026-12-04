package console

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

	// The first poll is the baseline; each later poll is one event, so 66
	// polls give 65 events, one more than the buffer holds. polls counts
	// ClusterStatus calls, which come before a poll publishes; polls run
	// one after another, so the 67th call means the 66th poll has
	// published.
	require.Eventually(t, func() bool { return b.polls.Load() >= 67 }, 10*time.Second, time.Millisecond)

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

	h.poll(ctx) // baseline: no events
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
	require.Equal(t, []string{"backend_unavailable", "backend_recovered", "leader_changed"}, types)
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
