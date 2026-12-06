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
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/leaderclient"
	"github.com/satyam709/distributed-fs/internal/retry"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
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

// File is a file a Put stored: its ID and the SHA-256 of its content, or
// of any of Alt when it is one of several Puts' (see ExpectedState).
type File struct {
	FileID string
	SHA    [32]byte
	Alt    [][32]byte
}

// newFile returns file id whose content has one of shas (at least one).
func newFile(id string, shas [][32]byte) File {
	f := File{FileID: id, SHA: shas[0]}
	if len(shas) > 1 {
		f.Alt = slices.Clone(shas[1:])
	}
	return f
}

// matches reports whether content with SHA-256 sha may be f's.
func (f File) matches(sha [32]byte) bool {
	return sha == f.SHA || slices.Contains(f.Alt, sha)
}

// Expected is what one name may hold once the workload has stopped.
//
//   - Required, if set, is the file the name must hold: a file known to
//     have been complete (a Put acknowledged it, or a Stat found it) and
//     never deleted (no Delete of its ID was even attempted).
//   - Maybe are files the name may hold, or not: an ambiguous Put's file
//     that no Stat ever found, or a file whose Delete was ambiguous.
//   - Unknown are the SHAs of the name's ambiguous Puts whose file ID is
//     unknown, if not every one of them was pinned by a Stat: the name may
//     hold a file with an ID seen nowhere else, and its content must then
//     be one of those Puts'.
//   - Gone are the IDs a Delete definitely removed.
type Expected struct {
	Required *File
	Maybe    []File
	Unknown  [][32]byte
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
	if len(e.Unknown) > 0 {
		return newFile(fileID, e.Unknown), nil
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
//     it to one of the name's unknown-ID Puts (a name can have several, as
//     a retired name is Put again later): it is known, and its content is
//     that of one of them. Each pin uses up one of those Puts.
//
// An error means the history itself names a file no Put explains.
func ExpectedState(h *History) (map[string]Expected, error) {
	h.mu.Lock()
	ops := slices.Clone(h.ops)
	h.mu.Unlock()

	type fileState struct {
		name           string
		shas           [][32]byte // its content's SHA-256 is one of these
		known          bool       // acknowledged by its Put, or found by a Stat
		deleted, maybe bool       // a definite / an ambiguous Delete
	}
	type unknownPuts struct {
		shas [][32]byte // of every unknown-ID Put of the name
		left int        // how many of them no Stat has pinned
	}
	files := map[string]*fileState{}
	unknown := map[string]*unknownPuts{}

	// Puts first, so every Stat and Delete meets the files they made.
	for _, r := range ops {
		if r.in.Kind != OpPut || (!r.out.OK && !r.out.Ambiguous) {
			continue
		}
		if r.out.FileID == "" {
			u := unknown[r.in.Name]
			if u == nil {
				u = &unknownPuts{}
				unknown[r.in.Name] = u
			}
			u.shas = append(u.shas, r.in.SHA)
			u.left++
			continue
		}
		files[r.out.FileID] = &fileState{name: r.in.Name, shas: [][32]byte{r.in.SHA}, known: r.out.OK}
	}
	var errs []error
	for _, r := range ops {
		if r.in.Kind != OpStat || !r.out.OK {
			continue
		}
		f, ok := files[r.out.FileID]
		u := unknown[r.in.Name]
		switch {
		case ok && f.name == r.in.Name:
			f.known = true
		case !ok && u != nil && u.left > 0:
			files[r.out.FileID] = &fileState{name: r.in.Name, shas: slices.Clone(u.shas), known: true}
			u.left--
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
		file := newFile(id, f.shas)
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
	for name, u := range unknown {
		if u.left == 0 {
			continue
		}
		e := get(name)
		e.Unknown = slices.Clone(u.shas)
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

	// Verified is what the last CheckDownloads verified.
	Verified Downloads
	// Pinned, if set, is the run's pinned file (see uploadPinned), which
	// CheckDownloads also verifies.
	Pinned *File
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

// Downloads counts what CheckDownloads verified: names holding their
// Required file, names holding an optional one (Maybe or Unknown), each
// downloaded with the right SHA-256, and names rightly empty.
type Downloads struct {
	Required, Optional, Empty int
}

// nameState is what checkName found a name to hold.
type nameState int

const (
	nameEmpty nameState = iota
	nameRequired
	nameOptional
)

// CheckDownloads checks every name of the run against final (see
// ExpectedState): a name with a Required file holds it; any file a name
// holds is one a Put explains, and downloads through the SDK with the
// SHA-256 of that Put's data; the pinned file, if any, holds its content.
// Transient errors are retried until deadline; wrong content fails at
// once. It counts what it verified among the workers' names in
// iv.Verified.
func (iv *Invariants) CheckDownloads(ctx context.Context, final map[string]Expected, deadline time.Time) error {
	iv.Verified = Downloads{}
	var errs []error
	for k := range NumWorkers {
		for i := range NamesPerWorker {
			name := Name(iv.seed, k, i)
			var wrong error
			var found nameState
			err := pollUntil(ctx, deadline, func(ctx context.Context) error {
				var err error
				found, err = iv.checkName(ctx, name, final[name])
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
				continue
			}
			switch found {
			case nameRequired:
				iv.Verified.Required++
			case nameOptional:
				iv.Verified.Optional++
			default:
				iv.Verified.Empty++
			}
		}
	}
	if iv.Pinned != nil {
		name := PinnedName(iv.seed)
		var wrong error
		err := pollUntil(ctx, deadline, func(ctx context.Context) error {
			_, err := iv.checkName(ctx, name, Expected{Required: iv.Pinned})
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
			errs = append(errs, fmt.Errorf("%s (pinned): %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// checkName checks what name holds against e, and says what it holds.
func (iv *Invariants) checkName(ctx context.Context, name string, e Expected) (nameState, error) {
	statCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := iv.meta.StatFile(statCtx, &pb_meta.StatFileRequest{FileName: name})
	cancel()
	if status.Code(err) == codes.NotFound {
		return nameEmpty, e.explainMissing()
	}
	if err != nil {
		return nameEmpty, fmt.Errorf("stat: %w", err)
	}
	fileID := resp.GetFile().GetFileId()
	want, err := e.explain(fileID)
	if err != nil {
		return nameEmpty, err
	}
	held := nameOptional
	if e.Required != nil {
		held = nameRequired
	}

	dlCtx, cancel := context.WithTimeout(ctx, 2*rpcTimeout)
	defer cancel()
	out := filepath.Join(iv.dir, strings.ReplaceAll(name, "/", "_"))
	res, err := iv.sdk.Download(dlCtx, name, out, nil)
	if err != nil {
		return held, fmt.Errorf("download: %w", err)
	}
	if res.FileID != fileID {
		return held, fmt.Errorf("download got file %s, stat %s", res.FileID, fileID)
	}
	got, err := fileSHA(out)
	if err != nil {
		return held, err
	}
	if !want.matches(got) {
		return held, fmt.Errorf("%w: file %s downloads with SHA-256 %x, its Put's data has %x (or one of %d others)",
			errWrongContent, fileID, got, want.SHA, len(want.Alt))
	}
	return held, nil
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
// lost or allocated, and fails if that does not happen by deadline. Its
// failure carries a dump of every chunk below RF (see replicationReport).
func (iv *Invariants) CheckReplication(ctx context.Context, deadline time.Time) error {
	err := pollUntil(ctx, deadline, func(ctx context.Context) error {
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
	if err != nil {
		err = fmt.Errorf("%w\n%s", err, iv.replicationReport(ctx))
	}
	return err
}

// replicationReport describes, for a failed CheckReplication, every chunk
// the leader's FSM holds below ReplicationFactor (or allocated): its
// replica view, which storage nodes hold it on disk and whether their copy
// verifies, and its repair jobs; and every storage node as the FSM sees it
// next to its real address.
func (iv *Invariants) replicationReport(ctx context.Context) string {
	f := iv.c.LeaderFSM()
	if f == nil {
		return "replication report: no metadata leader"
	}
	var b strings.Builder
	b.WriteString("replication report:\n")
	index := map[string]int{}
	for i := range NumStorage {
		id := iv.c.StorageNodeID(i)
		index[id] = i
		e, err := f.GetNode(id)
		if err != nil {
			fmt.Fprintf(&b, "  node %s: not in the FSM (%v); real addr %s\n", id, err, iv.c.StorageAddr(i))
			continue
		}
		fmt.Fprintf(&b, "  node %s: status %s, FSM addr %s, real addr %s\n", id, e.Status, e.Address, iv.c.StorageAddr(i))
	}
	jobs := map[string][]string{}
	jctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := iv.admin.ListRepairJobs(jctx, &pb_meta.ListRepairJobsRequest{Limit: 1000})
	cancel()
	if err != nil {
		fmt.Fprintf(&b, "  repair jobs: %v\n", err)
	}
	for _, j := range resp.GetJobs() {
		jobs[j.GetChunkId()] = append(jobs[j.GetChunkId()], fmt.Sprintf("%s %s->%s %s attempts=%d err=%q",
			j.GetJobId(), j.GetSourceNodeId(), j.GetTargetNodeId(), j.GetStatus(), j.GetAttempts(), j.GetError()))
	}
	ids := append(f.ListChunkIDs(fsm.ChunkStatusComplete), f.ListChunkIDs(fsm.ChunkStatusAllocated)...)
	for _, id := range ids {
		view, err := f.ReplicaView(id)
		if err != nil {
			continue
		}
		rec, err := f.GetChunk(id)
		if err != nil || (rec.Status == fsm.ChunkStatusComplete && view.Durable >= ReplicationFactor) {
			continue
		}
		var serving, sources []string
		for _, n := range view.Serving {
			serving = append(serving, n.NodeID)
		}
		for _, n := range view.Sources {
			sources = append(sources, n.NodeID)
		}
		var onDisk []string
		for i := range NumStorage {
			st := iv.c.Store(i)
			if !st.Exists(id) {
				continue
			}
			state := "ok"
			if _, err := st.Verify(id); err != nil {
				state = "corrupt"
			}
			onDisk = append(onDisk, iv.c.StorageNodeID(i)+"("+state+")")
		}
		fmt.Fprintf(&b, "  chunk %s (file %s, %s): replicas %v, serving %v, sources %v, on disk %v\n",
			id, rec.FileID, rec.Status, view.Replicas, serving, sources, onDisk)
		for _, j := range jobs[id] {
			fmt.Fprintf(&b, "    job %s\n", j)
		}
	}
	return b.String()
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

// CheckDeletesReclaimed polls ClusterStatus until no chunk is deleting,
// and fails if that does not happen by deadline (Guarantee 7). A deleted
// file's chunks stay deleting, and listed on their nodes, until each
// replica's node has deleted its copy and reported it, or turned dead, so
// CheckNoOrphans alone would pass with every delete still pending. Once no
// chunk is deleting, the records of the deleted files are purged too.
func (iv *Invariants) CheckDeletesReclaimed(ctx context.Context, deadline time.Time) error {
	return pollUntil(ctx, deadline, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		defer cancel()
		resp, err := iv.admin.ClusterStatus(ctx, &pb_meta.ClusterStatusRequest{})
		if err != nil {
			return fmt.Errorf("cluster status: %w", err)
		}
		if n := resp.GetChunkHealth().GetDeleting(); n != 0 {
			return fmt.Errorf("%d chunks of deleted files still deleting", n)
		}
		return nil
	})
}

// ---------------------------------------------------------------------------
// Flipped replicas (Review Focus 4)
// ---------------------------------------------------------------------------

// Flip is a byte the injector flipped: in chunk ChunkID's file on storage
// node Node (an index).
type Flip struct {
	Node    int
	ChunkID string
}

// ReadFlippedReplicas reads every replica of every flipped chunk still live
// (in the FSM and not being deleted) through the storage node that holds
// it, the flipped node included whether or not the FSM still lists it, and
// returns how many flipped chunks were still live and how many reads it
// made.
//
// Review Focus 4 asks that a corrupt replica be repaired, and only a read
// finds one: there is no scrubber, the workload never downloads, and a
// download reads one replica per chunk. A node that reads a corrupt
// replica quarantines it and reports it, and the leader re-replicates the
// chunk, which CheckReplication then waits for; CheckFlipsRepaired checks
// the outcome. A read's own error (DataLoss for the corrupt replica) is
// expected and ignored.
func (iv *Invariants) ReadFlippedReplicas(ctx context.Context, flips []Flip) (live, reads int, err error) {
	f := iv.c.LeaderFSM()
	if f == nil {
		return 0, 0, errors.New("no metadata leader")
	}
	index := map[string]int{} // node ID -> storage index
	for i := range NumStorage {
		index[iv.c.StorageNodeID(i)] = i
	}
	for _, fl := range flips {
		rec, err := f.GetChunk(fl.ChunkID)
		if err != nil || rec.Status == fsm.ChunkStatusDeleting {
			continue // deleted: nothing to repair
		}
		live++
		nodes := map[int]bool{fl.Node: true}
		for _, id := range rec.Replicas {
			if i, ok := index[id]; ok {
				nodes[i] = true
			}
		}
		for _, i := range slices.Sorted(maps.Keys(nodes)) {
			iv.readReplica(ctx, iv.c.StorageAddr(i), fl.ChunkID)
			reads++
		}
	}
	return live, reads, nil
}

// readReplica reads chunkID from the storage node at addr to its end,
// ignoring the outcome.
func (iv *Invariants) readReplica(ctx context.Context, addr, chunkID string) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	stream, err := pb_storage.NewStorageServiceClient(conn).GetChunk(ctx, &pb_storage.GetChunkRequest{ChunkId: chunkID})
	if err != nil {
		return
	}
	for {
		if _, err := stream.Recv(); err != nil {
			return
		}
	}
}

// CheckFlipsRepaired polls until every flipped chunk still live (in the
// FSM and not being deleted) has a sound replica set, and fails if that
// does not happen by deadline (Review Focus 4):
//
//   - at least ReplicationFactor serving replicas;
//   - every listed replica present on its node and passing Store.Verify;
//   - the flipped node not listed unless its copy verifies again, and not
//     holding its corrupt copy unlisted either.
//
// "The flipped node no longer holds the chunk" is not enough: a quarantine
// alone produces that state, and FSM chunk health counts the replica as
// serving until the eviction the node reports (asynchronously, through
// raft) lands, so CheckReplication may pass before any repair. A
// quarantined replica that is never re-replicated leaves fewer than RF
// serving replicas, or a listed replica its node does not hold. Call it
// only once the Injector has stopped.
func (iv *Invariants) CheckFlipsRepaired(ctx context.Context, flips []Flip, deadline time.Time) error {
	return pollUntil(ctx, deadline, func(context.Context) error {
		f := iv.c.LeaderFSM()
		if f == nil {
			return errors.New("no metadata leader")
		}
		index := map[string]int{} // node ID -> storage index
		for i := range NumStorage {
			index[iv.c.StorageNodeID(i)] = i
		}
		var errs []error
		for _, fl := range flips {
			if err := iv.flipRepaired(f, index, fl); err != nil {
				errs = append(errs, fmt.Errorf("chunk %s flipped on %s: %w", fl.ChunkID, iv.c.StorageNodeID(fl.Node), err))
			}
		}
		return errors.Join(errs...)
	})
}

// flipRepaired checks one flip (see CheckFlipsRepaired).
func (iv *Invariants) flipRepaired(f *fsm.MetadataFSM, index map[string]int, fl Flip) error {
	rec, err := f.GetChunk(fl.ChunkID)
	if err != nil || rec.Status == fsm.ChunkStatusDeleting {
		return nil // deleted: its bytes are garbage awaiting collection
	}
	view, err := f.ReplicaView(fl.ChunkID)
	if err != nil {
		return nil // deleted meanwhile
	}
	var errs []error
	if view.Durable < ReplicationFactor {
		errs = append(errs, fmt.Errorf("%d serving replicas, want %d (replicas %v)", view.Durable, ReplicationFactor, view.Replicas))
	}
	listed := false
	for _, id := range view.Replicas {
		i, ok := index[id]
		if !ok {
			errs = append(errs, fmt.Errorf("replica on unknown node %s", id))
			continue
		}
		listed = listed || i == fl.Node
		st := iv.c.Store(i)
		if !st.Exists(fl.ChunkID) {
			errs = append(errs, fmt.Errorf("listed on %s, which does not hold it", id))
			continue
		}
		if _, err := st.Verify(fl.ChunkID); err != nil {
			errs = append(errs, fmt.Errorf("listed on %s, whose copy is corrupt: %w", id, err))
		}
	}
	if st := iv.c.Store(fl.Node); !listed && st.Exists(fl.ChunkID) {
		if _, err := st.Verify(fl.ChunkID); err != nil {
			errs = append(errs, errors.New("the flipped node still holds its corrupt copy, unlisted"))
		}
	}
	return errors.Join(errs...)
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
	// okPolls and failedPolls count the polls observed and those that
	// failed (see PollFailed).
	okPolls, failedPolls int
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
	l.okPolls++
	at := time.Since(l.start)
	var out []StatusEvent
	for _, ev := range console.Diff(prev, next) {
		out = append(out, StatusEvent{At: at, Event: ev})
	}
	l.events = append(l.events, out...)
	return out
}

// PollFailed counts a poll that got no answer: the leader may be down or
// changing.
func (l *StatusLog) PollFailed() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failedPolls++
}

// Polls returns the number of polls observed and of polls that failed.
func (l *StatusLog) Polls() (ok, failed int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.okPolls, l.failedPolls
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

// LivenessSampleInterval is how often the runner samples storage node
// statuses from the metadata FSMs (see DeathSampler). A false death is
// undone only once the node's next heartbeat (every 200 ms under
// FastStorage) is processed and its revival committed. Samples every
// 50 ms see any dead mark that lasts 50 ms or more; ClusterStatus polls,
// every StatusPollInterval, miss more than half of the marks that last
// one heartbeat interval.
const LivenessSampleInterval = 50 * time.Millisecond

// MinLivenessCoverage is the least share of the judged window the FSM
// samples must cover for CheckNoFalseDeaths to pass. Time more than two
// sample intervals after the previous successful sample is blind. Samples
// read every running metadata node's FSM and never wait on a restart, so
// they fail only while no metadata node runs unisolated, which the fault
// budget rules out; blind time comes from the scheduler starving the
// sampler on a busy machine. On the 2-CPU dev VM, every run of make chaos
// SEEDS=1-3 had 100% coverage; 90% leaves room for a slower machine while
// failing a sampler that stopped or ran for only part of the window.
const MinLivenessCoverage = 0.90

// Death is a storage node seen dead in a metadata FSM.
type Death struct {
	NodeID string
	// At is when a sample first saw it, since the run started.
	At time.Duration
	// MarkedAt is the dead mark's time, the node entry's UpdatedAt.
	MarkedAt time.Time
}

// SampleStats summarise a DeathSampler's samples.
type SampleStats struct {
	// OK counts samples that read at least one running metadata node's
	// FSM, Failed those that read none.
	OK, Failed int
	// Window is the judged window; Blind the part of it the successful
	// samples did not cover; LongestGap the longest time between two
	// successful samples (or a window end and the nearest one).
	Window, Blind, LongestGap time.Duration
}

// Coverage is the share of the window the samples covered, 0 for an empty
// window.
func (st SampleStats) Coverage() float64 {
	if st.Window <= 0 {
		return 0
	}
	return 1 - float64(st.Blind)/float64(st.Window)
}

// DeathSampler records the storage nodes seen dead in samples of the
// metadata FSMs over the judged window of Guarantee 5, and how well the
// samples covered it. Only dead marks made within the window are judged:
// a restarted metadata node replays its log, older deaths included. It is
// safe for concurrent use.
type DeathSampler struct {
	runStart time.Time // Death.At counts from it
	begin    time.Time // the window's start
	allow    time.Duration

	mu     sync.Mutex
	stats  SampleStats
	lastOK time.Time
	seen   map[string]time.Time // node ID -> the MarkedAt of its recorded death
	deaths []Death
}

// NewDeathSampler returns a sampler whose window begins at begin, taking a
// sample every interval; Death.At counts from runStart.
func NewDeathSampler(runStart, begin time.Time, interval time.Duration) *DeathSampler {
	return &DeathSampler{runStart: runStart, begin: begin, allow: 2 * interval, lastOK: begin, seen: map[string]time.Time{}}
}

// Sample records a sample taken at now: nodes are the storage node entries
// read from the FSMs, and ok tells whether any running metadata node's FSM
// was read. It returns the deaths seen for the first time.
func (s *DeathSampler) Sample(now time.Time, nodes []fsm.NodeEntry, ok bool) []Death {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !ok {
		s.stats.Failed++
		return nil
	}
	s.stats.OK++
	s.cover(now)
	var fresh []Death
	for _, n := range nodes {
		if n.Status != fsm.NodeStatusDead || n.UpdatedAt.Before(s.begin) {
			continue
		}
		if prev, dup := s.seen[n.NodeID]; dup && prev.Equal(n.UpdatedAt) {
			continue
		}
		s.seen[n.NodeID] = n.UpdatedAt
		d := Death{NodeID: n.NodeID, At: now.Sub(s.runStart), MarkedAt: n.UpdatedAt}
		s.deaths = append(s.deaths, d)
		fresh = append(fresh, d)
	}
	return fresh
}

// Finish closes the window at now.
func (s *DeathSampler) Finish(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cover(now)
	s.stats.Window = now.Sub(s.begin)
}

// cover accounts for the time since the last successful sample. Callers
// hold s.mu.
func (s *DeathSampler) cover(now time.Time) {
	gap := now.Sub(s.lastOK)
	s.stats.LongestGap = max(s.stats.LongestGap, gap)
	if gap > s.allow {
		s.stats.Blind += gap - s.allow
	}
	s.lastOK = now
}

// Stats returns the sample statistics; Window is set by Finish.
func (s *DeathSampler) Stats() SampleStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Deaths returns the deaths seen, in the order first seen.
func (s *DeathSampler) Deaths() []Death {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.deaths)
}

// CheckNoFalseDeaths checks Guarantee 5: no storage node outside faulted
// (node IDs the injector ever killed or isolated) was marked dead within
// the judged window, the fault phase and the quiet tail (see Run). It
// judges two observers:
//
//   - sampled, the metadata FSMs sampled every LivenessSampleInterval: it
//     must have succeeded at least once and covered at least
//     MinLivenessCoverage of the window;
//   - log, the ClusterStatus polls, every StatusPollInterval: at least one
//     must have succeeded.
//
// A death undone within one sample interval can still go unseen.
func CheckNoFalseDeaths(_ context.Context, log *StatusLog, sampled *DeathSampler, faulted map[string]bool) error {
	var errs []error
	st := sampled.Stats()
	switch {
	case st.OK == 0:
		errs = append(errs, fmt.Errorf("no FSM sample succeeded (%d failed): node liveness was not observed", st.Failed))
	case st.Coverage() < MinLivenessCoverage:
		errs = append(errs, fmt.Errorf("FSM samples cover %.1f%% of the %.1fs window, below %.0f%% (%d ok, %d failed, longest gap %v)",
			100*st.Coverage(), st.Window.Seconds(), 100*MinLivenessCoverage, st.OK, st.Failed, st.LongestGap))
	}
	if ok, failed := log.Polls(); ok == 0 {
		errs = append(errs, fmt.Errorf("no ClusterStatus poll succeeded (%d failed)", failed))
	}
	for _, d := range sampled.Deaths() {
		if !faulted[d.NodeID] {
			errs = append(errs, fmt.Errorf("storage node %s, never killed or isolated, was marked dead at %.3fs (seen in an FSM sample at %.3fs)",
				d.NodeID, d.MarkedAt.Sub(sampled.runStart).Seconds(), d.At.Seconds()))
		}
	}
	for _, ev := range log.Events() {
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
