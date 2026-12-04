//go:build integration

package console

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"github.com/satyam709/distributed-fs/console"
	"github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/internal/logging"
)

const (
	testPassword = "secret"
	pollInterval = 200 * time.Millisecond
)

// sseFrame is one server-sent event: its type and raw data.
type sseFrame struct {
	event string
	data  string
}

// startConsole runs a hub and the console HTTP server in-process against
// metaAddrs, logs in, and returns the stream of /api/events frames.
func startConsole(t *testing.T, metaAddrs []string) <-chan sseFrame {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	backend, err := console.NewGRPCBackend(ctx, metaAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = backend.Close() })

	hash, err := bcrypt.GenerateFromPassword([]byte(testPassword), bcrypt.MinCost)
	require.NoError(t, err)
	cfg := console.Config{
		HTTPAddr:          "127.0.0.1:0",
		MetadataAddrs:     metaAddrs,
		AdminPasswordHash: hash,
		SessionTTL:        time.Hour,
		PollInterval:      pollInterval,
		MaxUploadBytes:    1 << 20,
	}

	hub := console.NewHub(backend, cfg.PollInterval, logging.NewCLogger())
	hubDone := make(chan struct{})
	go func() {
		hub.Run(ctx)
		close(hubDone)
	}()
	srv := httptest.NewServer(console.NewServer(cfg, backend, nil, nil, console.WithHub(hub)))
	// Cleanups run last-in first-out: stop the hub (ending the stream)
	// before closing the server.
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		cancel()
		<-hubDone
	})

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/api/login",
		strings.NewReader(`{"password":"`+testPassword+`"}`))
	require.NoError(t, err)
	req.Header.Set("X-DFS-Console", "1")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	cookies := resp.Cookies()
	require.NotEmpty(t, cookies)

	req, err = http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/events", nil)
	require.NoError(t, err)
	for _, c := range cookies {
		req.AddCookie(c)
	}
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

	frames := make(chan sseFrame, 1024)
	go func() {
		defer close(frames)
		defer func() { _ = resp.Body.Close() }()
		r := bufio.NewReader(resp.Body)
		var f sseFrame
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\n")
			switch {
			case line == "":
				if f.event != "" {
					frames <- f
				}
				f = sseFrame{}
			case strings.HasPrefix(line, "event: "):
				f.event = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				f.data += strings.TrimPrefix(line, "data: ")
			}
		}
	}()
	return frames
}

// snapshotFrame is the part of the snapshot frame the tests read.
type snapshotFrame struct {
	Cluster struct {
		Raft struct {
			LeaderID string `json:"leader_id"`
		} `json:"raft"`
		StorageNodes []struct {
			NodeID string `json:"node_id"`
			Status string `json:"status"`
		} `json:"storage_nodes"`
	} `json:"cluster"`
}

// nextFrame returns the next frame, failing the test if none arrives
// before deadline.
func nextFrame(t *testing.T, frames <-chan sseFrame, deadline time.Time) (sseFrame, bool) {
	t.Helper()
	select {
	case f, ok := <-frames:
		require.True(t, ok, "event stream ended")
		return f, true
	case <-time.After(time.Until(deadline)):
		return sseFrame{}, false
	}
}

// waitSnapshot reads the first frame, which must be a snapshot, waiting for
// the hub's first poll if the stream opened before it.
func waitSnapshot(t *testing.T, frames <-chan sseFrame) snapshotFrame {
	t.Helper()
	f, ok := nextFrame(t, frames, time.Now().Add(10*time.Second))
	require.True(t, ok, "no snapshot frame")
	require.Equal(t, "snapshot", f.event)
	var s snapshotFrame
	require.NoError(t, json.Unmarshal([]byte(f.data), &s), f.data)
	return s
}

func decodeEvent(t *testing.T, f sseFrame) console.Event {
	t.Helper()
	var ev console.Event
	require.NoError(t, json.Unmarshal([]byte(f.data), &ev), f.data)
	require.Equal(t, f.event, ev.Type)
	return ev
}

// TestPoller_FollowsLeaderChange kills the metadata leader while the
// console streams events. The poller must follow the new leader: the
// stream yields leader_changed, and no live storage node is reported dead.
func TestPoller_FollowsLeaderChange(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullClusterWith(t, 3, 3, testutil.FullClusterOptions{
		Meta:    []testutil.MetaOption{testutil.FastLiveness},
		Storage: []testutil.StorageOption{testutil.FastStorage},
	})
	defer fc.Shutdown()
	mc := fc.MetaCluster

	frames := startConsole(t, fc.MetaAddrs())
	s := waitSnapshot(t, frames)
	// The stream may open before the hub's first poll; then the snapshot
	// is empty and the first poll emits nothing, so read the leader from
	// the cluster instead of relying on it.
	oldLeader := mc.LeaderIndex()
	require.GreaterOrEqual(t, oldLeader, 0)
	oldLeaderID := mc.Apps[oldLeader].Config.NodeID
	if s.Cluster.Raft.LeaderID != "" {
		require.Equal(t, oldLeaderID, s.Cluster.Raft.LeaderID)
	}
	// Let the hub take at least one poll as its baseline.
	time.Sleep(3 * pollInterval)

	t.Logf("killing leader %s", oldLeaderID)
	require.NoError(t, mc.Apps[oldLeader].Shutdown(context.Background()))

	checkNoDeath := func(ev console.Event) {
		if ev.Type == console.EventNodeStatusChanged {
			require.NotEqual(t, "dead", ev.Data["to"], "live storage node reported dead: %v", ev.Data)
		}
	}

	var changed *console.Event
	deadline := time.Now().Add(30 * time.Second)
	for changed == nil {
		f, ok := nextFrame(t, frames, deadline)
		require.True(t, ok, "no leader_changed within 30s")
		ev := decodeEvent(t, f)
		t.Logf("event %s %v", ev.Type, ev.Data)
		checkNoDeath(ev)
		if ev.Type == console.EventLeaderChanged {
			changed = &ev
		}
	}
	require.Equal(t, oldLeaderID, changed.Data["from"])
	require.NotEmpty(t, changed.Data["to"])
	require.NotEqual(t, oldLeaderID, changed.Data["to"])

	// Keep watching for longer than the dead timeout (3s) after the new
	// leader takes over: no mass node death.
	quiet := time.Now().Add(5 * time.Second)
	for {
		f, ok := nextFrame(t, frames, quiet)
		if !ok {
			break
		}
		ev := decodeEvent(t, f)
		t.Logf("event %s %v", ev.Type, ev.Data)
		checkNoDeath(ev)
	}
}

// TestPoller_NodeDeathEvent stops a storage node and expects the stream to
// report it suspect or dead.
func TestPoller_NodeDeathEvent(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullClusterWith(t, 3, 3, testutil.FullClusterOptions{
		Meta:    []testutil.MetaOption{testutil.FastLiveness},
		Storage: []testutil.StorageOption{testutil.FastStorage},
	})
	defer fc.Shutdown()

	frames := startConsole(t, fc.MetaAddrs())
	waitSnapshot(t, frames)
	time.Sleep(3 * pollInterval)

	victim := fc.StorageNodes[1].GetNodeID()
	t.Logf("stopping storage node %s", victim)
	fc.StorageNodes[1].Stop()

	deadline := time.Now().Add(30 * time.Second)
	for {
		f, ok := nextFrame(t, frames, deadline)
		require.True(t, ok, "no node_status_changed for %s within 30s", victim)
		ev := decodeEvent(t, f)
		t.Logf("event %s %v", ev.Type, ev.Data)
		if ev.Type != console.EventNodeStatusChanged || ev.Data["node_id"] != victim {
			continue
		}
		to := ev.Data["to"]
		require.Contains(t, []any{"suspect", "dead"}, to)
		require.Equal(t, "alive", ev.Data["from"])
		return
	}
}
