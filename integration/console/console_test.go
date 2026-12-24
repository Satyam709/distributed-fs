//go:build integration

package console

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"github.com/satyam709/distributed-fs/client/dfsclient"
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

// consoleServer is an in-process console with a logged-in session.
type consoleServer struct {
	url     string
	cookies []*http.Cookie
}

// do sends a request with the session cookies and the CSRF header.
func (c *consoleServer) do(t *testing.T, ctx context.Context, method, path string, body io.Reader, contentType string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, body)
	require.NoError(t, err)
	for _, ck := range c.cookies {
		req.AddCookie(ck)
	}
	req.Header.Set("X-DFS-Console", "1")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	return resp
}

// startConsoleServer runs a hub and the console HTTP server, with file
// operations over the client SDK, in-process against metaAddrs, and logs
// in. The server stops when ctx is cancelled and the test ends.
func startConsoleServer(t *testing.T, ctx context.Context, cancel context.CancelFunc, metaAddrs []string) *consoleServer {
	t.Helper()

	backend, err := console.NewGRPCBackend(ctx, metaAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = backend.Close() })

	dir := t.TempDir()
	client, err := dfsclient.New(
		dfsclient.WithMetadataAddrs(metaAddrs...),
		dfsclient.WithChunkSize(1<<20),
		dfsclient.WithManifestDir(filepath.Join(dir, "manifests")),
		dfsclient.WithRetryAttempts(3),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	files := console.NewSDKFileOps(client, dir)

	hash, err := bcrypt.GenerateFromPassword([]byte(testPassword), bcrypt.MinCost)
	require.NoError(t, err)
	cfg := console.Config{
		HTTPAddr:          "127.0.0.1:0",
		MetadataAddrs:     metaAddrs,
		AdminPasswordHash: hash,
		SessionTTL:        time.Hour,
		PollInterval:      pollInterval,
		MaxUploadBytes:    8 << 20,
	}

	hub := console.NewHub(backend, cfg.PollInterval, logging.NewCLogger())
	hubDone := make(chan struct{})
	go func() {
		hub.Run(ctx)
		close(hubDone)
	}()
	srv := httptest.NewServer(console.NewServer(cfg, backend, files, nil, console.WithHub(hub)))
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
	return &consoleServer{url: srv.URL, cookies: cookies}
}

// startConsole starts a console against metaAddrs and returns the stream
// of /api/events frames.
func startConsole(t *testing.T, metaAddrs []string) <-chan sseFrame {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cs := startConsoleServer(t, ctx, cancel, metaAddrs)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cs.url+"/api/events", nil)
	require.NoError(t, err)
	for _, c := range cs.cookies {
		req.AddCookie(c)
	}
	resp, err := http.DefaultClient.Do(req)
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

// decodeCluster decodes a cluster frame, which carries the full state in
// the snapshot frame's encoding.
func decodeCluster(t *testing.T, f sseFrame) snapshotFrame {
	t.Helper()
	require.Equal(t, console.EventCluster, f.event)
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

	// checkNoDeath fails on any frame, a diff event or a full cluster
	// frame, that reports a storage node dead.
	checkNoDeath := func(f sseFrame) (console.Event, bool) {
		if f.event == console.EventCluster {
			for _, n := range decodeCluster(t, f).Cluster.StorageNodes {
				require.NotEqual(t, "dead", n.Status, "live storage node %s reported dead", n.NodeID)
			}
			return console.Event{}, false
		}
		ev := decodeEvent(t, f)
		t.Logf("event %s %v", ev.Type, ev.Data)
		if ev.Type == console.EventNodeStatusChanged {
			require.NotEqual(t, "dead", ev.Data["to"], "live storage node reported dead: %v", ev.Data)
		}
		return ev, true
	}

	var changed *console.Event
	deadline := time.Now().Add(30 * time.Second)
	for changed == nil {
		f, ok := nextFrame(t, frames, deadline)
		require.True(t, ok, "no leader_changed within 30s")
		ev, isEvent := checkNoDeath(f)
		if isEvent && ev.Type == console.EventLeaderChanged {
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
		checkNoDeath(f)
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
		if f.event == console.EventCluster {
			continue // full state; the feed event is what this test checks
		}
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

// TestConsole_UploadDownloadDeleteRoundTrip sends a 3 MiB random file
// through the HTTP API, downloads it byte-identical, then deletes it and
// waits for its layout to go 404.
func TestConsole_UploadDownloadDeleteRoundTrip(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullClusterWith(t, 3, 3, testutil.FullClusterOptions{
		Storage: []testutil.StorageOption{testutil.FastStorage},
	})
	defer fc.Shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	cs := startConsoleServer(t, ctx, cancel, fc.MetaAddrs())

	data := make([]byte, 3<<20)
	_, err := rand.Read(data)
	require.NoError(t, err)

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "console/roundtrip.bin")
	require.NoError(t, err)
	_, err = fw.Write(data)
	require.NoError(t, err)
	require.NoError(t, mw.Close())

	resp := cs.do(t, ctx, http.MethodPost, "/api/files", &body, mw.FormDataContentType())
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, resp.StatusCode, string(raw))
	var up struct {
		FileID    string `json:"file_id"`
		FileName  string `json:"file_name"`
		TotalSize int64  `json:"total_size"`
	}
	require.NoError(t, json.Unmarshal(raw, &up), string(raw))
	require.NotEmpty(t, up.FileID)
	require.Equal(t, "roundtrip.bin", up.FileName)
	require.Equal(t, int64(len(data)), up.TotalSize)

	resp = cs.do(t, ctx, http.MethodGet, "/api/files/"+up.FileID+"/download", nil, "")
	got, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(got))
	require.Equal(t, `attachment; filename="roundtrip.bin"`, resp.Header.Get("Content-Disposition"))
	require.True(t, bytes.Equal(data, got), "downloaded bytes differ from the upload")

	resp = cs.do(t, ctx, http.MethodDelete, "/api/files/"+up.FileID, nil, "")
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)

	// A deleted file is tombstoned until the storage nodes drop its
	// replicas on their next heartbeats; then its record is purged.
	// The condition runs off the test goroutine, so it must not use require.
	layoutReq, err := http.NewRequestWithContext(ctx, http.MethodGet, cs.url+"/api/files/"+up.FileID+"/layout", nil)
	require.NoError(t, err)
	for _, ck := range cs.cookies {
		layoutReq.AddCookie(ck)
	}
	require.Eventually(t, func() bool {
		resp, err := http.DefaultClient.Do(layoutReq)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusNotFound
	}, 30*time.Second, 200*time.Millisecond, "layout of the deleted file never became 404")
}
