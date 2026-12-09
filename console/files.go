package console

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
)

// FileOps is the browser file-transfer API: upload, download and delete.
type FileOps interface {
	// Upload stores size bytes read from r under name.
	Upload(ctx context.Context, r io.Reader, size int64, name string) (*dfsclient.UploadResult, error)
	// Download writes the file called name into w from offset 0 and
	// returns its name and size. The DFS downloads files by name, so the
	// caller resolves a file ID to its name first.
	Download(ctx context.Context, name string, w io.WriterAt) (string, int64, error)
	// Delete deletes the file with ID fileID.
	Delete(ctx context.Context, fileID string) error
}

const (
	// multipartOverhead is how far the request body may exceed
	// MaxUploadBytes, for the multipart framing and the name field. The
	// file part itself is held to MaxUploadBytes.
	multipartOverhead = 64 << 10
	maxNameFieldBytes = 4 << 10
)

// SDKFileOps implements FileOps with the client SDK.
type SDKFileOps struct {
	c       *dfsclient.Client
	tempDir string
}

var _ FileOps = (*SDKFileOps)(nil)

// NewSDKFileOps returns FileOps over c. Downloads are staged in tempDir
// (os.TempDir() when empty).
func NewSDKFileOps(c *dfsclient.Client, tempDir string) FileOps {
	return &SDKFileOps{c: c, tempDir: tempDir}
}

func (o *SDKFileOps) Upload(ctx context.Context, r io.Reader, size int64, name string) (*dfsclient.UploadResult, error) {
	return o.c.UploadReader(ctx, r, size, name, nil)
}

// Download downloads into a private temp directory, then copies the file
// into w. The SDK writes its output atomically and verifies every chunk's
// checksum, so nothing reaches w unless the whole file was downloaded.
func (o *SDKFileOps) Download(ctx context.Context, name string, w io.WriterAt) (string, int64, error) {
	dir, err := os.MkdirTemp(o.tempDir, "dfs-console-download-*")
	if err != nil {
		return "", 0, fmt.Errorf("console: create download dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	res, err := o.c.Download(ctx, name, filepath.Join(dir, "file"), nil)
	if err != nil {
		return "", 0, err
	}
	f, err := os.Open(res.OutputPath)
	if err != nil {
		return "", 0, fmt.Errorf("console: open download: %w", err)
	}
	defer func() { _ = f.Close() }()
	n, err := io.Copy(io.NewOffsetWriter(w, 0), f)
	if err != nil {
		return "", 0, fmt.Errorf("console: copy download: %w", err)
	}
	return res.FileName, n, nil
}

func (o *SDKFileOps) Delete(ctx context.Context, fileID string) error {
	return o.c.Delete(ctx, fileID)
}

// uploadResponse is the JSON body of a successful upload.
type uploadResponse struct {
	FileID       string `json:"file_id"`
	FileName     string `json:"file_name"`
	TotalSize    int64  `json:"total_size"`
	ChunksTotal  int    `json:"chunks_total"`
	ChunksDone   int    `json:"chunks_done"`
	ChunksFailed int    `json:"chunks_failed"`
}

// handleUpload streams the multipart file part to a temp file, then uploads
// it through FileOps. The temp file is removed on every path.
func (s *server) handleUpload(w http.ResponseWriter, r *http.Request) {
	limit := s.cfg.MaxUploadBytes
	r.Body = http.MaxBytesReader(w, r.Body, limit+multipartOverhead)
	mr, err := r.MultipartReader()
	if err != nil {
		writeError(w, http.StatusBadRequest, "expected a multipart/form-data body")
		return
	}

	var (
		tmp      *os.File
		size     int64
		fileName string
		name     string
	)
	defer func() {
		if tmp != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()

	for {
		part, err := mr.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			writeUploadReadError(w, err)
			return
		}
		switch part.FormName() {
		case "file":
			if tmp != nil {
				writeError(w, http.StatusBadRequest, "more than one file part")
				return
			}
			fileName = part.FileName()
			if tmp, err = os.CreateTemp("", "dfs-console-upload-*"); err != nil {
				writeError(w, http.StatusInternalServerError, "create temp file: "+err.Error())
				return
			}
			n, err := io.Copy(tmp, io.LimitReader(part, limit+1))
			if err != nil {
				writeUploadReadError(w, err)
				return
			}
			if n > limit {
				writeError(w, http.StatusRequestEntityTooLarge,
					fmt.Sprintf("file exceeds the %d-byte upload limit", limit))
				return
			}
			size = n
		case "name":
			b, err := io.ReadAll(io.LimitReader(part, maxNameFieldBytes+1))
			if err != nil {
				writeUploadReadError(w, err)
				return
			}
			if len(b) > maxNameFieldBytes {
				writeError(w, http.StatusBadRequest, "name field too long")
				return
			}
			name = strings.TrimSpace(string(b))
		}
		_ = part.Close()
	}

	if tmp == nil {
		writeError(w, http.StatusBadRequest, `missing "file" part`)
		return
	}
	if name == "" {
		name = filepath.Base(fileName)
	}
	if name == "" || name == "." || name == ".." || name == "/" {
		writeError(w, http.StatusBadRequest, "invalid file name")
		return
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		writeError(w, http.StatusInternalServerError, "rewind temp file: "+err.Error())
		return
	}

	res, err := s.files.Upload(r.Context(), tmp, size, name)
	if errors.Is(err, dfsclient.ErrNameTaken) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeBackendError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, uploadResponse{
		FileID:       res.FileID,
		FileName:     res.FileName,
		TotalSize:    res.TotalSize,
		ChunksTotal:  res.ChunksTotal,
		ChunksDone:   res.ChunksDone,
		ChunksFailed: res.ChunksFailed,
	})
}

// writeUploadReadError answers a failure reading the request body: 413 if
// the body exceeded its limit, else 400 (a malformed or aborted body).
func writeUploadReadError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, http.StatusRequestEntityTooLarge,
			fmt.Sprintf("request body exceeds %d bytes", tooLarge.Limit))
		return
	}
	writeError(w, http.StatusBadRequest, "read upload: "+err.Error())
}

// handleDownload resolves the file's name from its ID, downloads it into a
// temp file and serves that as an attachment. A failed download sends no
// partial body, only a 502 JSON error.
//
// The DFS downloads by name, so if the name is overwritten between the
// lookup and the download, the newer file under that name is served.
func (s *server) handleDownload(w http.ResponseWriter, r *http.Request) {
	layout, err := s.backend.FileLayout(r.Context(), r.PathValue("id"))
	if err != nil {
		writeBackendError(w, err)
		return
	}
	name := layout.GetFile().GetFileName()
	if name == "" {
		writeError(w, http.StatusInternalServerError, "file has no name")
		return
	}

	tmp, err := os.CreateTemp("", "dfs-console-download-*")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "create temp file: "+err.Error())
		return
	}
	defer func() {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
	}()

	_, size, err := s.files.Download(r.Context(), name, tmp)
	if err != nil {
		writeError(w, http.StatusBadGateway, "download failed: "+err.Error())
		return
	}

	base := path.Base(name)
	w.Header().Set("Content-Disposition", attachmentHeader(base))
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, base, time.Time{}, io.NewSectionReader(tmp, 0, size))
}

// attachmentHeader is a Content-Disposition value for name, quoted with
// backslash escapes and with control characters replaced.
func attachmentHeader(name string) string {
	var b strings.Builder
	b.WriteString(`attachment; filename="`)
	for _, c := range name {
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteRune(c)
		case c < 0x20 || c == 0x7f:
			b.WriteByte('_')
		default:
			b.WriteRune(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func (s *server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if err := s.files.Delete(r.Context(), r.PathValue("id")); err != nil {
		writeBackendError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
