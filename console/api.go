package console

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/bcrypt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	csrfHeader = "X-DFS-Console"

	defaultRepairsLimit = 100
	maxRepairsLimit     = 1000
	defaultFilesLimit   = 50
	maxFilesLimit       = 500

	loginFailureDelay = 500 * time.Millisecond
	maxLoginBodyBytes = 4 << 10
)

var jsonOpts = protojson.MarshalOptions{EmitUnpopulated: true, UseProtoNames: true}

type server struct {
	cfg      Config
	backend  Backend
	files    FileOps
	static   fs.FS
	sessions *Sessions
	hub      *Hub
}

// Option configures NewServer.
type Option func(*server)

// WithHub serves the hub's live events at GET /api/events. Without it the
// route is not registered.
func WithHub(h *Hub) Option {
	return func(s *server) { s.hub = h }
}

// NewServer returns the console's HTTP handler: the JSON API under /api/
// and the single-page UI from static for every other path. files may be
// nil, in which case the file routes are not registered; static may be nil.
func NewServer(cfg Config, b Backend, files FileOps, static fs.FS, opts ...Option) http.Handler {
	if static == nil {
		static = emptyFS{}
	}
	s := &server{
		cfg:      cfg,
		backend:  b,
		files:    files,
		static:   static,
		sessions: NewSessions(cfg.SessionTTL, time.Now),
	}
	for _, o := range opts {
		o(s)
	}

	api := http.NewServeMux()
	api.HandleFunc("POST /api/login", s.handleLogin)
	api.HandleFunc("POST /api/logout", s.handleLogout)
	api.HandleFunc("GET /api/session", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	api.HandleFunc("GET /api/cluster", s.handleCluster)
	api.HandleFunc("GET /api/repairs", s.handleRepairs)
	api.HandleFunc("GET /api/files", s.handleListFiles)
	api.HandleFunc("GET /api/files/{id}/layout", s.handleFileLayout)
	api.HandleFunc("POST /api/nodes/{id}/drain", s.handleDrain)
	if s.files != nil {
		api.HandleFunc("POST /api/files", s.handleUpload)
		api.HandleFunc("GET /api/files/{id}/download", s.handleDownload)
		api.HandleFunc("DELETE /api/files/{id}", s.handleDelete)
	}
	if s.hub != nil {
		api.HandleFunc("GET /api/events", s.hub.handleEvents)
	}
	api.HandleFunc("/api/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "not found")
	})

	guarded := s.guard(api)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api" || strings.HasPrefix(r.URL.Path, "/api/") {
			guarded.ServeHTTP(w, r)
			return
		}
		s.serveSPA(w, r)
	})
}

// guard enforces the CSRF header on mutating requests (403) and a valid
// session on everything except login (401).
func (s *server) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodPost || r.Method == http.MethodDelete) && r.Header.Get(csrfHeader) != "1" {
			writeError(w, http.StatusForbidden, "missing "+csrfHeader+" header")
			return
		}
		isLogin := r.Method == http.MethodPost && r.URL.Path == "/api/login"
		if !isLogin && !s.sessions.Valid(r) {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Password string `json:"password"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, maxLoginBodyBytes)).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if bcrypt.CompareHashAndPassword(s.cfg.AdminPasswordHash, []byte(body.Password)) != nil {
		time.Sleep(loginFailureDelay)
		writeError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	c := s.sessions.Issue()
	c.Secure = s.cfg.CookieSecure
	http.SetCookie(w, &c)
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleLogout(w http.ResponseWriter, _ *http.Request) {
	http.SetCookie(w, clearedCookie(s.cfg.CookieSecure))
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) handleCluster(w http.ResponseWriter, r *http.Request) {
	resp, err := s.backend.ClusterStatus(r.Context())
	writeProto(w, resp, err)
}

func (s *server) handleRepairs(w http.ResponseWriter, r *http.Request) {
	limit, ok := parseLimit(w, r, defaultRepairsLimit, maxRepairsLimit)
	if !ok {
		return
	}
	resp, err := s.backend.ListRepairJobs(r.Context(), r.URL.Query().Get("status"), limit)
	writeProto(w, resp, err)
}

func (s *server) handleListFiles(w http.ResponseWriter, r *http.Request) {
	limit, ok := parseLimit(w, r, defaultFilesLimit, maxFilesLimit)
	if !ok {
		return
	}
	q := r.URL.Query()
	resp, err := s.backend.ListFiles(r.Context(), q.Get("prefix"), q.Get("after"), limit)
	writeProto(w, resp, err)
}

func (s *server) handleFileLayout(w http.ResponseWriter, r *http.Request) {
	resp, err := s.backend.FileLayout(r.Context(), r.PathValue("id"))
	writeProto(w, resp, err)
}

func (s *server) handleDrain(w http.ResponseWriter, r *http.Request) {
	if err := s.backend.DrainNode(r.Context(), r.PathValue("id")); err != nil {
		writeBackendError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// parseLimit reads the limit query parameter: def when absent, clamped to
// max. A malformed or negative limit is answered with 400 and ok=false.
func parseLimit(w http.ResponseWriter, r *http.Request, def, max int) (int32, bool) {
	v := r.URL.Query().Get("limit")
	if v == "" {
		return int32(def), true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		writeError(w, http.StatusBadRequest, "invalid limit")
		return 0, false
	}
	if n == 0 {
		n = def
	}
	return int32(min(n, max)), true
}

// serveSPA serves the static file at the request path if it exists, else
// index.html so the UI's client-side router can handle the path.
func (s *server) serveSPA(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(path.Clean("/"+r.URL.Path), "/")
	if name != "" {
		if fi, err := fs.Stat(s.static, name); err == nil && !fi.IsDir() {
			http.ServeFileFS(w, r, s.static, name)
			return
		}
	}
	if _, err := fs.Stat(s.static, "index.html"); err != nil {
		http.NotFound(w, r)
		return
	}
	// Serve index.html without ServeFileFS's redirect of /index.html to /.
	f, err := s.static.Open("index.html")
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(f)
	if err != nil {
		http.Error(w, "read index.html", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(data)
}

// emptyFS is an fs.FS with no files.
type emptyFS struct{}

func (emptyFS) Open(name string) (fs.File, error) {
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

func writeProto(w http.ResponseWriter, m proto.Message, err error) {
	if err != nil {
		writeBackendError(w, err)
		return
	}
	data, err := jsonOpts.Marshal(m)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encode response: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

// writeBackendError maps a gRPC status to an HTTP status.
func writeBackendError(w http.ResponseWriter, err error) {
	code := status.Code(err)
	if errors.Is(err, context.DeadlineExceeded) {
		code = codes.DeadlineExceeded
	}
	msg := err.Error()
	if st, ok := status.FromError(err); ok {
		msg = st.Message()
	}
	writeError(w, httpStatus(code), msg)
}

func httpStatus(c codes.Code) int {
	switch c {
	case codes.NotFound:
		return http.StatusNotFound
	case codes.InvalidArgument:
		return http.StatusBadRequest
	case codes.AlreadyExists:
		return http.StatusConflict
	case codes.Unavailable, codes.DeadlineExceeded:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
