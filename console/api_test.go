package console

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
)

// fakeBackend records the arguments it is called with and returns err from
// every method when err is set.
type fakeBackend struct {
	mu          sync.Mutex
	err         error
	cluster     *pb_meta.ClusterStatusResponse
	repairsArgs []any
	filesArgs   []any
	layoutID    string
	drained     []string
}

func (f *fakeBackend) ClusterStatus(context.Context) (*pb_meta.ClusterStatusResponse, error) {
	if f.err != nil {
		return nil, f.err
	}
	if f.cluster != nil {
		return f.cluster, nil
	}
	return &pb_meta.ClusterStatusResponse{}, nil
}

func (f *fakeBackend) ListRepairJobs(_ context.Context, st string, limit int32) (*pb_meta.ListRepairJobsResponse, error) {
	f.mu.Lock()
	f.repairsArgs = []any{st, limit}
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return &pb_meta.ListRepairJobsResponse{}, nil
}

func (f *fakeBackend) FileLayout(_ context.Context, fileID string) (*pb_meta.FileLayoutResponse, error) {
	f.mu.Lock()
	f.layoutID = fileID
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return &pb_meta.FileLayoutResponse{File: &pb_meta.FileInfo{FileId: fileID}}, nil
}

func (f *fakeBackend) ListFiles(_ context.Context, prefix, after string, limit int32) (*pb_meta.ListFilesResponse, error) {
	f.mu.Lock()
	f.filesArgs = []any{prefix, after, limit}
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return &pb_meta.ListFilesResponse{}, nil
}

func (f *fakeBackend) DrainNode(_ context.Context, nodeID string) error {
	if f.err != nil {
		return f.err
	}
	f.mu.Lock()
	f.drained = append(f.drained, nodeID)
	f.mu.Unlock()
	return nil
}

func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		HTTPAddr:          ":0",
		MetadataAddrs:     []string{"meta:9000"},
		AdminPasswordHash: testHash(t),
		SessionTTL:        time.Hour,
		PollInterval:      time.Second,
		MaxUploadBytes:    1 << 20,
	}
}

func newTestServer(t *testing.T, b Backend) http.Handler {
	t.Helper()
	return NewServer(testConfig(t), b, nil, nil)
}

// doAPI sends a request with the session cookie c (if any) and the CSRF
// header on mutating methods.
func doAPI(t *testing.T, h http.Handler, method, path string, c *http.Cookie) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	if c != nil {
		req.AddCookie(c)
	}
	if method == http.MethodPost || method == http.MethodDelete {
		req.Header.Set("X-DFS-Console", "1")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func loggedIn(t *testing.T, b Backend) (http.Handler, *http.Cookie) {
	t.Helper()
	h := newTestServer(t, b)
	return h, sessionCookie(t, login(t, h, "secret"))
}

func TestAPI_ClusterJSONUsesProtoNames(t *testing.T) {
	h, c := loggedIn(t, &fakeBackend{})

	rec := doAPI(t, h, http.MethodGet, "/api/cluster", c)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Contains(t, body, "storage_nodes")
	require.Contains(t, body, "chunk_health")
	require.Contains(t, body, "replication_factor")
	require.NotContains(t, body, "storageNodes")
}

func TestAPI_ErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want int
	}{
		{status.Error(codes.NotFound, "file not found"), http.StatusNotFound},
		{status.Error(codes.InvalidArgument, "bad id"), http.StatusBadRequest},
		{status.Error(codes.AlreadyExists, "exists"), http.StatusConflict},
		{status.Error(codes.Unavailable, "no leader"), http.StatusServiceUnavailable},
		{status.Error(codes.DeadlineExceeded, "slow"), http.StatusServiceUnavailable},
		{context.DeadlineExceeded, http.StatusServiceUnavailable},
		{status.Error(codes.Internal, "boom"), http.StatusInternalServerError},
		{status.Error(codes.PermissionDenied, "nope"), http.StatusInternalServerError},
	} {
		fb := &fakeBackend{}
		h, c := loggedIn(t, fb)
		fb.err = tc.err

		for _, r := range []struct{ method, path string }{
			{http.MethodGet, "/api/cluster"},
			{http.MethodGet, "/api/repairs"},
			{http.MethodGet, "/api/files"},
			{http.MethodGet, "/api/files/f1/layout"},
			{http.MethodPost, "/api/nodes/n1/drain"},
		} {
			rec := doAPI(t, h, r.method, r.path, c)
			require.Equal(t, tc.want, rec.Code, "%v %s", tc.err, r.path)
			var body map[string]string
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			require.NotEmpty(t, body["error"])
		}
	}
}

func TestAPI_LimitsClamped(t *testing.T) {
	fb := &fakeBackend{}
	h, c := loggedIn(t, fb)

	require.Equal(t, http.StatusOK, doAPI(t, h, http.MethodGet, "/api/repairs?status=pending&limit=99999", c).Code)
	require.Equal(t, []any{"pending", int32(1000)}, fb.repairsArgs)

	require.Equal(t, http.StatusOK, doAPI(t, h, http.MethodGet, "/api/files?prefix=a&after=tok&limit=99999", c).Code)
	require.Equal(t, []any{"a", "tok", int32(500)}, fb.filesArgs)

	// Defaults.
	require.Equal(t, http.StatusOK, doAPI(t, h, http.MethodGet, "/api/repairs", c).Code)
	require.Equal(t, []any{"", int32(100)}, fb.repairsArgs)
	require.Equal(t, http.StatusOK, doAPI(t, h, http.MethodGet, "/api/files", c).Code)
	require.Equal(t, []any{"", "", int32(50)}, fb.filesArgs)

	// A malformed limit is rejected.
	require.Equal(t, http.StatusBadRequest, doAPI(t, h, http.MethodGet, "/api/files?limit=ten", c).Code)
	require.Equal(t, http.StatusBadRequest, doAPI(t, h, http.MethodGet, "/api/repairs?limit=-1", c).Code)
}

func TestAPI_LayoutAndDrain(t *testing.T) {
	fb := &fakeBackend{}
	h, c := loggedIn(t, fb)

	rec := doAPI(t, h, http.MethodGet, "/api/files/f-123/layout", c)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "f-123", fb.layoutID)
	require.Contains(t, rec.Body.String(), `"file_id":"f-123"`)

	rec = doAPI(t, h, http.MethodPost, "/api/nodes/node-7/drain", c)
	require.Equal(t, http.StatusNoContent, rec.Code)
	require.Equal(t, []string{"node-7"}, fb.drained)
}

func TestAPI_FileRoutesAbsentWithoutFileOps(t *testing.T) {
	h, c := loggedIn(t, &fakeBackend{})
	require.Equal(t, http.StatusNotFound, doAPI(t, h, http.MethodDelete, "/api/files/f1", c).Code)
	require.Equal(t, http.StatusNotFound, doAPI(t, h, http.MethodGet, "/api/files/f1/download", c).Code)
}

func TestAPI_SPAFallback(t *testing.T) {
	static := fstest.MapFS{
		"index.html":    {Data: []byte("<html>app</html>")},
		"assets/app.js": {Data: []byte("console.log(1)")},
	}
	h := NewServer(testConfig(t), &fakeBackend{}, nil, static)

	for _, path := range []string{"/", "/files/abc", "/nodes/n1/x"} {
		rec := doAPI(t, h, http.MethodGet, path, nil)
		require.Equal(t, http.StatusOK, rec.Code, path)
		require.Equal(t, "<html>app</html>", rec.Body.String(), path)
	}

	rec := doAPI(t, h, http.MethodGet, "/assets/app.js", nil)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "console.log(1)", rec.Body.String())

	c := sessionCookie(t, login(t, h, "secret"))
	rec = doAPI(t, h, http.MethodGet, "/api/nope", c)
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	var body map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.NotEmpty(t, body["error"])

	// Unknown API paths still need a session.
	require.Equal(t, http.StatusUnauthorized, doAPI(t, h, http.MethodGet, "/api/nope", nil).Code)
}

func TestAPI_NilStaticServes404(t *testing.T) {
	h := newTestServer(t, &fakeBackend{})
	require.Equal(t, http.StatusNotFound, doAPI(t, h, http.MethodGet, "/files/abc", nil).Code)
}

func TestBackendErr_StatuslessErrorIsUnavailable(t *testing.T) {
	require.NoError(t, backendErr(nil))
	require.Equal(t, codes.Unavailable, status.Code(backendErr(errors.New("leaderclient: RPC failed after 5 attempts"))))
	require.Equal(t, codes.NotFound, status.Code(backendErr(status.Error(codes.NotFound, "x"))))
	require.ErrorIs(t, backendErr(context.Canceled), context.Canceled)
	require.ErrorIs(t, backendErr(context.DeadlineExceeded), context.DeadlineExceeded)
}
