package console

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
)

// fakeFileOps records what reaches the SDK.
type fakeFileOps struct {
	mu sync.Mutex

	uploads   int
	upData    []byte
	upSize    int64
	upName    string
	uploadErr error
	dlName    string
	dlContent []byte
	dlErr     error
	deleted   []string
	deleteErr error
}

func (f *fakeFileOps) Upload(_ context.Context, r io.Reader, size int64, name string) (*dfsclient.UploadResult, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploads++
	f.upData, f.upSize, f.upName = data, size, name
	if f.uploadErr != nil {
		return nil, f.uploadErr
	}
	return &dfsclient.UploadResult{FileID: "f-new", FileName: name, TotalSize: size, ChunksTotal: 1, ChunksDone: 1}, nil
}

func (f *fakeFileOps) Download(_ context.Context, name string, w io.WriterAt) (string, int64, error) {
	f.mu.Lock()
	f.dlName = name
	f.mu.Unlock()
	if f.dlErr != nil {
		return "", 0, f.dlErr
	}
	if _, err := w.WriteAt(f.dlContent, 0); err != nil {
		return "", 0, err
	}
	return name, int64(len(f.dlContent)), nil
}

func (f *fakeFileOps) Delete(_ context.Context, fileID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteErr != nil {
		return f.deleteErr
	}
	f.deleted = append(f.deleted, fileID)
	return nil
}

// namedBackend is a fakeBackend whose FileLayout reports a file name.
type namedBackend struct {
	*fakeBackend
	fileName string
}

func (b *namedBackend) FileLayout(ctx context.Context, fileID string) (*pb_meta.FileLayoutResponse, error) {
	resp, err := b.fakeBackend.FileLayout(ctx, fileID)
	if err != nil {
		return nil, err
	}
	resp.File.FileName = b.fileName
	return resp, nil
}

// fileServer returns a logged-in console with file routes, and points
// os.TempDir at a fresh directory, which it returns.
func fileServer(t *testing.T, b Backend, files FileOps) (http.Handler, *http.Cookie, string) {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	h := NewServer(testConfig(t), b, files, nil)
	return h, sessionCookie(t, login(t, h, "secret")), tmp
}

// multipartBody encodes a form with the file part (and the name field when
// name is non-empty).
func multipartBody(t *testing.T, fileName string, content []byte, name string) (*bytes.Buffer, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	if name != "" {
		require.NoError(t, mw.WriteField("name", name))
	}
	fw, err := mw.CreateFormFile("file", fileName)
	require.NoError(t, err)
	_, err = fw.Write(content)
	require.NoError(t, err)
	require.NoError(t, mw.Close())
	return &buf, mw.FormDataContentType()
}

func postUpload(t *testing.T, h http.Handler, c *http.Cookie, body io.Reader, contentType string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/files", body)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-DFS-Console", "1")
	req.AddCookie(c)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func requireDirEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "temp files left behind")
}

func TestUpload_StreamsToSDK(t *testing.T) {
	ff := &fakeFileOps{}
	h, c, tmp := fileServer(t, &fakeBackend{}, ff)

	content := bytes.Repeat([]byte("dfs-console-"), 10000)
	body, ct := multipartBody(t, "dir/report.bin", content, "")
	rec := postUpload(t, h, c, body, ct)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.Equal(t, content, ff.upData)
	require.Equal(t, int64(len(content)), ff.upSize)
	require.Equal(t, "report.bin", ff.upName)
	var res map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &res))
	require.Equal(t, "f-new", res["file_id"])
	require.Equal(t, "report.bin", res["file_name"])
	require.EqualValues(t, len(content), res["total_size"])
	requireDirEmpty(t, tmp)

	// The name field overrides the part's file name.
	body, ct = multipartBody(t, "local.bin", []byte("x"), "reports/remote.bin")
	rec = postUpload(t, h, c, body, ct)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.Equal(t, "reports/remote.bin", ff.upName)

	// A name already taken is a conflict.
	ff.uploadErr = dfsclient.ErrNameTaken
	body, ct = multipartBody(t, "taken.bin", []byte("x"), "")
	rec = postUpload(t, h, c, body, ct)
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	requireDirEmpty(t, tmp)
}

func TestUpload_TooLarge413(t *testing.T) {
	ff := &fakeFileOps{}
	h, c, tmp := fileServer(t, &fakeBackend{}, ff)

	content := make([]byte, testConfig(t).MaxUploadBytes+1)
	body, ct := multipartBody(t, "big.bin", content, "")
	rec := postUpload(t, h, c, body, ct)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), `"error"`)
	require.Zero(t, ff.uploads, "an oversized upload reached the SDK")
	requireDirEmpty(t, tmp)
}

// failingReader yields data, then fails as an aborted connection would.
type failingReader struct{ data io.Reader }

func (r *failingReader) Read(p []byte) (int, error) {
	n, err := r.data.Read(p)
	if errors.Is(err, io.EOF) {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func TestUpload_AbortedBodyCleansTemp(t *testing.T) {
	ff := &fakeFileOps{}
	h, c, tmp := fileServer(t, &fakeBackend{}, ff)

	body, ct := multipartBody(t, "aborted.bin", bytes.Repeat([]byte("a"), 64<<10), "")
	// Cut the body mid-file.
	cut := io.LimitReader(body, int64(body.Len()/2))
	rec := postUpload(t, h, c, &failingReader{data: cut}, ct)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Zero(t, ff.uploads)
	requireDirEmpty(t, tmp)
}

func TestUpload_EmptyFile(t *testing.T) {
	ff := &fakeFileOps{}
	h, c, tmp := fileServer(t, &fakeBackend{}, ff)

	body, ct := multipartBody(t, "empty.bin", nil, "")
	rec := postUpload(t, h, c, body, ct)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.Equal(t, 1, ff.uploads)
	require.Zero(t, ff.upSize)
	require.Empty(t, ff.upData)
	require.Equal(t, "empty.bin", ff.upName)
	requireDirEmpty(t, tmp)
}

func TestUpload_RejectsDotName(t *testing.T) {
	ff := &fakeFileOps{}
	h, c, tmp := fileServer(t, &fakeBackend{}, ff)

	for _, tc := range []struct{ fileName, name string }{
		{".", ""},
		{"..", ""},
		{"x.bin", "."},
	} {
		body, ct := multipartBody(t, tc.fileName, []byte("x"), tc.name)
		rec := postUpload(t, h, c, body, ct)
		require.Equal(t, http.StatusBadRequest, rec.Code, "%+v: %s", tc, rec.Body.String())
	}

	// A form without a file part is rejected too.
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	require.NoError(t, mw.WriteField("name", "x.bin"))
	require.NoError(t, mw.Close())
	rec := postUpload(t, h, c, &buf, mw.FormDataContentType())
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())

	// So is a body that is not multipart.
	rec = postUpload(t, h, c, bytes.NewReader([]byte("{}")), "application/json")
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())

	require.Zero(t, ff.uploads)
	requireDirEmpty(t, tmp)
}

func TestDownload_SetsAttachmentHeader(t *testing.T) {
	ff := &fakeFileOps{dlContent: []byte("hello, console")}
	b := &namedBackend{fakeBackend: &fakeBackend{}, fileName: `reports/q"1".bin`}
	h, c, tmp := fileServer(t, b, ff)

	rec := doAPI(t, h, http.MethodGet, "/api/files/f-9/download", c)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "f-9", b.layoutID)
	require.Equal(t, `reports/q"1".bin`, ff.dlName)
	require.Equal(t, "hello, console", rec.Body.String())
	require.Equal(t, `attachment; filename="q\"1\".bin"`, rec.Header().Get("Content-Disposition"))
	require.Equal(t, "application/octet-stream", rec.Header().Get("Content-Type"))
	require.Equal(t, "14", rec.Header().Get("Content-Length"))
	requireDirEmpty(t, tmp)

	// An unknown file is 404 and never reaches the SDK.
	ff.dlName = ""
	b.err = status.Error(codes.NotFound, "no such file")
	rec = doAPI(t, h, http.MethodGet, "/api/files/missing/download", c)
	require.Equal(t, http.StatusNotFound, rec.Code)
	require.Empty(t, ff.dlName)
}

func TestDownload_FailureIs502NoBody(t *testing.T) {
	ff := &fakeFileOps{dlErr: errors.New("chunk checksum mismatch")}
	b := &namedBackend{fakeBackend: &fakeBackend{}, fileName: "data.bin"}
	h, c, tmp := fileServer(t, b, ff)

	rec := doAPI(t, h, http.MethodGet, "/api/files/f-1/download", c)
	require.Equal(t, http.StatusBadGateway, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	require.Empty(t, rec.Header().Get("Content-Disposition"))
	var body map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Contains(t, body["error"], "chunk checksum mismatch")
	requireDirEmpty(t, tmp)
}

func TestDelete_204(t *testing.T) {
	ff := &fakeFileOps{}
	h, c, _ := fileServer(t, &fakeBackend{}, ff)

	rec := doAPI(t, h, http.MethodDelete, "/api/files/f-3", c)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	require.Equal(t, []string{"f-3"}, ff.deleted)

	ff.deleteErr = status.Error(codes.NotFound, "no such file")
	rec = doAPI(t, h, http.MethodDelete, "/api/files/f-4", c)
	require.Equal(t, http.StatusNotFound, rec.Code)
}

func TestDrain_CallsBackend(t *testing.T) {
	fb := &fakeBackend{}
	h, c, _ := fileServer(t, fb, &fakeFileOps{})

	rec := doAPI(t, h, http.MethodPost, "/api/nodes/node-2/drain", c)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	require.Equal(t, []string{"node-2"}, fb.drained)

	fb.err = status.Error(codes.NotFound, "unknown node")
	rec = doAPI(t, h, http.MethodPost, "/api/nodes/node-x/drain", c)
	require.Equal(t, http.StatusNotFound, rec.Code)
}
