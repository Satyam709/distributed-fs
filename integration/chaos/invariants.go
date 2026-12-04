//go:build chaos || integration

package chaos

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	"github.com/satyam709/distributed-fs/console"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/leaderclient"
	"github.com/satyam709/distributed-fs/internal/retry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// invariantPoll is how often a polling invariant looks again.
const invariantPoll = 500 * time.Millisecond

// rpcTimeout bounds one metadata RPC of an invariant.
const rpcTimeout = 10 * time.Second

// ---------------------------------------------------------------------------
// Expected final state
// ---------------------------------------------------------------------------

// File is a file a Put stored: its ID and the SHA-256 of its content.
type File struct {
	FileID string
	SHA    [32]byte
}

// Expected is what one name may hold once the workload has stopped.
//
//   - Required, if set, is the file the name must hold: a file known to
//     have been complete (a Put acknowledged it, or a Stat found it) and
//     never deleted (no Delete of its ID was even attempted).
//   - Maybe are files the name may hold, or not: an ambiguous Put's file
//     that no Stat ever found, or a file whose Delete was ambiguous.
//   - Unknown is the SHA of an ambiguous Put whose file ID is unknown (no
//     Stat pinned it): the name may hold a file with an ID seen nowhere
//     else, and its content must then be that Put's.
//   - Gone are the IDs a Delete definitely removed.
type Expected struct {
	Required *File
	Maybe    []File
	Unknown  *[32]byte
	Gone     map[string]bool
}

// explain returns the file a name holding fileID must contain, or an error
// if no Put of the name explains fileID.
func (e Expected) explain(fileID string) (File, error) {
	switch {
	case e.Required != nil && e.Required.FileID == fileID:
		return *e.Required, nil
	case e.Required != nil:
		return File{}, fmt.Errorf("holds file %s, want acknowledged file %s", fileID, e.Required.FileID)
	case e.Gone[fileID]:
		return File{}, fmt.Errorf("holds file %s, which a Delete removed", fileID)
	}
	for _, f := range e.Maybe {
		if f.FileID == fileID {
			return f, nil
		}
	}
	if e.Unknown != nil {
		return File{FileID: fileID, SHA: *e.Unknown}, nil
	}
	return File{}, fmt.Errorf("holds file %s, which no Put explains", fileID)
}

// explainMissing returns an error if a name may not be empty.
func (e Expected) explainMissing() error {
	if e.Required != nil {
		return fmt.Errorf("acknowledged file %s is missing", e.Required.FileID)
	}
	return nil
}

// ExpectedState derives what every name of the history may hold once the
// workload has stopped. It needs no linearization: a Delete names a file
// ID, and every file ID belongs to one Put of one name, so a file's fate
// follows from the ops on its ID alone, whatever order the checker put
// them in.
//
//   - A file is known to exist once a Put acknowledged it or a Stat found
//     it. Only a Delete removes a complete file (the collector removes
//     uploads that never completed), and the workers record every Delete
//     they send, so a known file with no Delete of its ID is Required.
//   - A definite Delete makes it Gone; an ambiguous one makes it Maybe.
//   - An ambiguous Put's file nobody found is Maybe, or Unknown if its ID
//     is unknown. A Stat that finds an ID no Put of the name returned pins
//     it to that Put (a name has at most one: a failed Put retires the
//     name).
//
// An error means the history itself names a file no Put explains.
func ExpectedState(h *History) (map[string]Expected, error) {
	h.mu.Lock()
	ops := slices.Clone(h.ops)
	h.mu.Unlock()

	type fileState struct {
		name           string
		sha            [32]byte
		known          bool // acknowledged by its Put, or found by a Stat
		deleted, maybe bool // a definite / an ambiguous Delete
	}
	files := map[string]*fileState{}
	unknown := map[string]*[32]byte{} // name -> SHA of its unknown-ID Put

	// Puts first, so every Stat and Delete meets the files they made.
	for _, r := range ops {
		if r.in.Kind != OpPut || (!r.out.OK && !r.out.Ambiguous) {
			continue
		}
		if r.out.FileID == "" {
			sha := r.in.SHA
			unknown[r.in.Name] = &sha
			continue
		}
		files[r.out.FileID] = &fileState{name: r.in.Name, sha: r.in.SHA, known: r.out.OK}
	}
	var errs []error
	for _, r := range ops {
		if r.in.Kind != OpStat || !r.out.OK {
			continue
		}
		f, ok := files[r.out.FileID]
		switch {
		case ok && f.name == r.in.Name:
			f.known = true
		case !ok && unknown[r.in.Name] != nil:
			files[r.out.FileID] = &fileState{name: r.in.Name, sha: *unknown[r.in.Name], known: true}
			delete(unknown, r.in.Name)
		default:
			errs = append(errs, fmt.Errorf("stat of %s found file %s, which no Put of the name explains", r.in.Name, r.out.FileID))
		}
	}
	for _, r := range ops {
		if r.in.Kind != OpDelete {
			continue
		}
		f, ok := files[r.in.FileID]
		if !ok {
			continue // the Stat that named it already failed the history
		}
		switch {
		case r.out.OK:
			f.deleted = true
		case r.out.Ambiguous:
			f.maybe = true
		}
	}

	exp := map[string]Expected{}
	get := func(name string) Expected {
		e, ok := exp[name]
		if !ok {
			e.Gone = map[string]bool{}
		}
		return e
	}
	for _, id := range slices.Sorted(maps.Keys(files)) {
		f := files[id]
		e := get(f.name)
		file := File{FileID: id, SHA: f.sha}
		switch {
		case f.deleted:
			e.Gone[id] = true
		case f.maybe || !f.known:
			e.Maybe = append(e.Maybe, file)
		case e.Required != nil:
			errs = append(errs, fmt.Errorf("%s: acknowledged files %s and %s both live", f.name, e.Required.FileID, id))
		default:
			e.Required = &file
		}
		exp[f.name] = e
	}
	for name, sha := range unknown {
		e := get(name)
		e.Unknown = sha
		exp[name] = e
	}
	return exp, errors.Join(errs...)
}

// ---------------------------------------------------------------------------
// Invariants
// ---------------------------------------------------------------------------

// Invariants checks a cluster's state once its workload has stopped and
// its faults are healed.
type Invariants struct {
	c     *Cluster
	seed  uint64
	sdk   *dfsclient.Client
	lc    *leaderclient.LeaderAwareClient
	meta  pb_meta.MetadataServiceClient
	admin pb_meta.AdminServiceClient
	dir   string // download directory
}

// NewInvariants returns the invariants of the run of c with seed. It is
// closed at the end of the test.
func NewInvariants(t interface {
	Helper()
	Fatalf(string, ...any)
	TempDir() string
	Cleanup(func())
	Logf(string, ...any)
}, c *Cluster, seed uint64) *Invariants {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	lc, err := leaderclient.New(ctx, c.MetaAddrs(), retry.DefaultPolicy())
	if err != nil {
		t.Fatalf("chaos: invariants: %v", err)
	}
	t.Cleanup(func() { _ = lc.Close() })
	return &Invariants{
		c:     c,
		seed:  seed,
		sdk:   c.NewClient(t),
		lc:    lc,
		meta:  pb_meta.NewMetadataServiceClient(lc),
		admin: pb_meta.NewAdminServiceClient(lc),
		dir:   t.TempDir(),
	}
}

// pollUntil calls try every invariantPoll until it returns nil, and
// returns its last error if the deadline passes (or ctx ends) first.
func pollUntil(ctx context.Context, deadline time.Time, try func(context.Context) error) error {
	for {
		err := try(ctx)
		if err == nil {
			return nil
		}
		if time.Now().Add(invariantPoll).After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last: %w)", ctx.Err(), err)
		case <-time.After(invariantPoll):
		}
	}
}

// errWrongContent marks a download whose bytes differ from the Put's:
// retrying cannot fix that.
var errWrongContent = errors.New("wrong content")

// CheckDownloads checks every name of the run against final (see
// ExpectedState): a name with a Required file holds it; any file a name
// holds is one a Put explains, and downloads through the SDK with the
// SHA-256 of that Put's data. Transient errors are retried until
// deadline; wrong content fails at once.
func (iv *Invariants) CheckDownloads(ctx context.Context, final map[string]Expected, deadline time.Time) error {
	var errs []error
	for k := range NumWorkers {
		for i := range NamesPerWorker {
			name := Name(iv.seed, k, i)
			var wrong error
			err := pollUntil(ctx, deadline, func(ctx context.Context) error {
				err := iv.checkName(ctx, name, final[name])
				if errors.Is(err, errWrongContent) {
					wrong = err
					return nil
				}
				return err
			})
			if wrong != nil {
				err = wrong
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", name, err))
			}
		}
	}
	return errors.Join(errs...)
}

// checkName checks what name holds against e.
func (iv *Invariants) checkName(ctx context.Context, name string, e Expected) error {
	statCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := iv.meta.StatFile(statCtx, &pb_meta.StatFileRequest{FileName: name})
	cancel()
	if status.Code(err) == codes.NotFound {
		return e.explainMissing()
	}
	if err != nil {
		return fmt.Errorf("stat: %w", err)
	}
	fileID := resp.GetFile().GetFileId()
	want, err := e.explain(fileID)
	if err != nil {
		return err
	}

	dlCtx, cancel := context.WithTimeout(ctx, 2*rpcTimeout)
	defer cancel()
	out := filepath.Join(iv.dir, strings.ReplaceAll(name, "/", "_"))
	res, err := iv.sdk.Download(dlCtx, name, out, nil)
	if err != nil {
		return fmt.Errorf("download: %w", err)
	}
	if res.FileID != fileID {
		return fmt.Errorf("download got file %s, stat %s", res.FileID, fileID)
	}
	got, err := fileSHA(out)
	if err != nil {
		return err
	}
	if got != want.SHA {
		return fmt.Errorf("%w: file %s downloads with SHA-256 %x, its Put's data has %x", errWrongContent, fileID, got, want.SHA)
	}
	return nil
}

func fileSHA(path string) ([32]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [32]byte{}, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return [32]byte{}, err
	}
	return [32]byte(h.Sum(nil)), nil
}

// CheckReplication polls ClusterStatus until no chunk is under-replicated,
// lost or allocated, and fails if that does not happen by deadline.
func (iv *Invariants) CheckReplication(ctx context.Context, deadline time.Time) error {
	return pollUntil(ctx, deadline, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		defer cancel()
		resp, err := iv.admin.ClusterStatus(ctx, &pb_meta.ClusterStatusRequest{})
		if err != nil {
			return fmt.Errorf("cluster status: %w", err)
		}
		h := resp.GetChunkHealth()
		if h.GetUnderReplicated() != 0 || h.GetLost() != 0 || h.GetAllocated() != 0 {
			return fmt.Errorf("chunk health not converged: %d under-replicated, %d lost, %d allocated (%d healthy, %d deleting)",
				h.GetUnderReplicated(), h.GetLost(), h.GetAllocated(), h.GetHealthy(), h.GetDeleting())
		}
		return nil
	})
}

// CheckNoOrphans polls until every chunk each storage node stores is one
// the leader's FSM lists the node as a replica of, and fails if that does
// not happen by deadline. Call it only once the Injector has stopped.
func (iv *Invariants) CheckNoOrphans(ctx context.Context, deadline time.Time) error {
	return pollUntil(ctx, deadline, func(context.Context) error {
		f := iv.c.LeaderFSM()
		if f == nil {
			return errors.New("no metadata leader")
		}
		var errs []error
		for i := range NumStorage {
			nodeID := iv.c.StorageNodeID(i)
			stored, err := iv.c.Store(i).List()
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: list chunks: %w", nodeID, err))
				continue
			}
			listed, _ := f.GetChunksByNode(nodeID)
			var orphans []string
			for _, id := range stored {
				if _, ok := slices.BinarySearch(listed, id); !ok {
					orphans = append(orphans, id)
				}
			}
			if len(orphans) > 0 {
				slices.Sort(orphans)
				errs = append(errs, fmt.Errorf("%s stores %d chunks the FSM does not list on it: %v", nodeID, len(orphans), orphans))
			}
		}
		return errors.Join(errs...)
	})
}

// ---------------------------------------------------------------------------
// Node liveness log (Guarantee 5)
// ---------------------------------------------------------------------------

// StatusEvent is a console event of the status log, with the time since
// the log started.
type StatusEvent struct {
	At time.Duration
	console.Event
}

// StatusLog turns a series of ClusterStatus polls into console events (see
// console.Diff). The first poll is diffed against itself with every
// storage node alive, so a node already dead then shows as a change.
type StatusLog struct {
	start time.Time

	mu     sync.Mutex
	prev   *console.Snapshot
	events []StatusEvent
}

// NewStatusLog returns an empty log whose event times count from start.
func NewStatusLog(start time.Time) *StatusLog { return &StatusLog{start: start} }

// Observe adds a poll's events to the log and returns them.
func (l *StatusLog) Observe(cs *pb_meta.ClusterStatusResponse) []StatusEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	next := &console.Snapshot{Cluster: cs}
	prev := l.prev
	if prev == nil {
		base := proto.Clone(cs).(*pb_meta.ClusterStatusResponse)
		for _, n := range base.GetStorageNodes() {
			n.Status = "alive"
		}
		prev = &console.Snapshot{Cluster: base}
	}
	l.prev = next
	at := time.Since(l.start)
	var out []StatusEvent
	for _, ev := range console.Diff(prev, next) {
		out = append(out, StatusEvent{At: at, Event: ev})
	}
	l.events = append(l.events, out...)
	return out
}

// Events returns the log's events, oldest first.
func (l *StatusLog) Events() []StatusEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// String renders the events one per line.
func (l *StatusLog) String() string {
	var b strings.Builder
	for _, ev := range l.Events() {
		fmt.Fprintln(&b, ev)
	}
	return b.String()
}

func (ev StatusEvent) String() string {
	keys := slices.Sorted(maps.Keys(ev.Data))
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%v", k, ev.Data[k]))
	}
	return fmt.Sprintf("status [%8.3fs] %s %s", ev.At.Seconds(), ev.Type, strings.Join(parts, " "))
}

// CheckNoFalseDeaths checks that no storage node outside faulted (node
// IDs the injector ever killed or isolated) was ever marked dead in log.
func CheckNoFalseDeaths(_ context.Context, log []StatusEvent, faulted map[string]bool) error {
	var errs []error
	for _, ev := range log {
		if ev.Type != console.EventNodeStatusChanged || ev.Data["to"] != "dead" {
			continue
		}
		id, _ := ev.Data["node_id"].(string)
		if !faulted[id] {
			errs = append(errs, fmt.Errorf("storage node %s, never killed or isolated, was marked dead at %.3fs (was %v)",
				id, ev.At.Seconds(), ev.Data["from"]))
		}
	}
	return errors.Join(errs...)
}
