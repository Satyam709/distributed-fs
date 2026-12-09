//go:build chaos || integration

package chaos

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	testutil "github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/internal/leaderclient"
	"github.com/satyam709/distributed-fs/internal/retry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Workload shape.
const (
	NumWorkers     = 4
	NamesPerWorker = 8
	// MaxPayload is the largest Put payload; sizes are uniform in
	// [0, MaxPayload].
	MaxPayload = 300 << 10
	// OpTimeout bounds every operation.
	OpTimeout = 10 * time.Second
)

// Op weights, out of 100.
const (
	weightPut    = 40
	weightStat   = 30
	weightDelete = 15
	weightList   = 15
)

// Prefix is the namespace of a run with seed.
func Prefix(seed uint64) string { return fmt.Sprintf("chaos/%d/", seed) }

// PinnedName is the name of the pinned file of the run with seed: outside
// Prefix, so the workers' Lists never see it.
func PinnedName(seed uint64) string { return fmt.Sprintf("chaos-pinned/%d", seed) }

// PinnedChunks is how many chunks the pinned file spans: enough that every
// storage node likely holds one.
const PinnedChunks = 8

// pinnedStream is the PCG stream of the pinned file's payload (workers use
// 1..NumWorkers, the fault loop 0x5eed).
const pinnedStream = 0x9e11ed

// pinnedPayload returns the pinned file's content for seed.
func pinnedPayload(seed uint64) []byte {
	rng := rand.New(rand.NewPCG(seed, pinnedStream))
	data := make([]byte, PinnedChunks*ChunkSize)
	var word [8]byte
	for i := 0; i < len(data); i += len(word) {
		binary.LittleEndian.PutUint64(word[:], rng.Uint64())
		copy(data[i:], word[:])
	}
	return data
}

// uploadPinned uploads the pinned file of the run with seed and returns it
// and its chunk IDs. It is never deleted nor recorded in the history; the
// fault loop flips its chunks first, so a flipped replica is still live at
// the end (see Injector.PreferChunks), and CheckDownloads verifies it.
func uploadPinned(ctx context.Context, t testutil.TB, c *Cluster, seed uint64) (File, []string, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*OpTimeout)
	defer cancel()
	cl, err := NewSDKClient(ctx, c.NewClient(t), c.MetaAddrs())
	if err != nil {
		return File{}, nil, err
	}
	defer func() { _ = cl.Close() }()
	data := pinnedPayload(seed)
	id, err := cl.Put(ctx, PinnedName(seed), data)
	if err != nil {
		return File{}, nil, err
	}
	f := c.LeaderFSM()
	if f == nil {
		return File{}, nil, errors.New("no metadata leader")
	}
	recs, err := f.GetFileChunks(id)
	if err != nil {
		return File{}, nil, err
	}
	ids := make([]string, 0, len(recs))
	for _, rec := range recs {
		ids = append(ids, rec.ChunkID)
	}
	return File{FileID: id, SHA: sha256.Sum256(data)}, ids, nil
}

// Name is name i of worker k in the run with seed.
func Name(seed uint64, k, i int) string { return fmt.Sprintf("%sw%d-n%d", Prefix(seed), k, i) }

// Client is what a Worker needs from the cluster.
type Client interface {
	// Put uploads data under name and returns its file ID. When it fails,
	// the file ID is still returned if the upload learned it.
	Put(ctx context.Context, name string, data []byte) (fileID string, err error)
	// Stat returns the ID of the complete file under name, or a NotFound
	// error.
	Stat(ctx context.Context, name string) (fileID string, err error)
	// Delete deletes a file by ID; deleting a missing file succeeds.
	Delete(ctx context.Context, fileID string) error
	// List returns the names of the complete files under prefix.
	List(ctx context.Context, prefix string) ([]string, error)
}

// Classify reports whether err is a definite failure: one after which the
// operation certainly had no effect. Every other error is ambiguous: the
// operation may or may not have taken effect, so it must never be recorded
// as failed. A nil error is not a failure. Puts use the narrower
// putFailedDefinitely.
func Classify(err error) (definiteFailure bool) {
	if err == nil {
		return false
	}
	if errors.Is(err, dfsclient.ErrNameTaken) {
		return true
	}
	switch status.Code(err) {
	case codes.InvalidArgument, codes.AlreadyExists, codes.NotFound:
		return true
	}
	return false
}

// putFailedDefinitely is Classify for a Put, which is narrower: only
// InvalidArgument (and NameTaken, which the caller checks first) is
// definite. NotFound is not: a CommitFile applied with its response lost
// is retried by the leader client, and if another worker deleted the file
// meanwhile the retry answers NotFound (ErrUploadExpired from the SDK)
// although the Put took effect. Recording that as failed would make
// Porcupine report a false violation (Review Focus 1).
func putFailedDefinitely(err error) bool {
	if errors.Is(err, dfsclient.ErrUploadExpired) {
		return false
	}
	return status.Code(err) == codes.InvalidArgument
}

func isNameTaken(err error) bool {
	return errors.Is(err, dfsclient.ErrNameTaken) || status.Code(err) == codes.AlreadyExists
}

// Worker runs a seeded random workload against one Client. Puts use only
// its own names; Stat, Delete and List range over every worker's.
type Worker struct {
	id     int
	seed   uint64
	client Client
	rng    *rand.Rand
	// retiredUntil holds, for each name whose Put failed or was
	// ambiguous, when it may be Put again. A Put that failed after
	// CreateFile leaves the name reserved (a file in the creating state,
	// which the model cannot see) until the upload lease expires and the
	// collector deletes it; reuseDelay outlasts both.
	retiredUntil map[string]time.Time
	// failed holds the names that ever had a failed or ambiguous Put. A
	// NameTaken on them may be a leftover reservation, so it carries no
	// information: it is dropped, and the name retired again.
	failed     map[string]bool
	reuseDelay time.Duration
	// now is the clock retirement runs on.
	now func() time.Time
	// stopped ends Run between operations (see Stop).
	stopped atomic.Bool
}

// NewWorker returns worker k of the run with seed; its random stream is
// PCG(seed, k+1). A name whose Put failed may be Put again reuseDelay
// later (see Cluster.NameReuseDelay).
func NewWorker(k int, seed uint64, c Client, reuseDelay time.Duration) *Worker {
	return &Worker{
		id:           k,
		seed:         seed,
		client:       c,
		rng:          rand.New(rand.NewPCG(seed, uint64(k+1))),
		retiredUntil: make(map[string]time.Time),
		failed:       make(map[string]bool),
		reuseDelay:   reuseDelay,
		now:          time.Now,
	}
}

// Run runs operations one after another, recording them in hist, until
// Stop is called or ctx is done. Stop lets the running op finish; an op
// still running when ctx ends is recorded as ambiguous, like any other op
// whose outcome is unknown, so stopping with Stop keeps the history
// smaller for the checker.
func (w *Worker) Run(ctx context.Context, hist *History) {
	for ctx.Err() == nil && !w.stopped.Load() {
		switch r := w.rng.IntN(100); {
		case r < weightPut:
			w.put(ctx, hist)
		case r < weightPut+weightStat:
			w.stat(ctx, hist, w.anyName())
		case r < weightPut+weightStat+weightDelete:
			w.delete(ctx, hist)
		default:
			w.list(ctx, hist)
		}
	}
}

// Stop makes Run return once its current operation is done. It is safe
// to call from another goroutine.
func (w *Worker) Stop() { w.stopped.Store(true) }

// anyName picks a name of any worker.
func (w *Worker) anyName() string {
	return Name(w.seed, w.rng.IntN(NumWorkers), w.rng.IntN(NamesPerWorker))
}

func (w *Worker) put(ctx context.Context, hist *History) {
	now := w.now()
	var live []string
	for i := range NamesPerWorker {
		if name := Name(w.seed, w.id, i); !now.Before(w.retiredUntil[name]) {
			live = append(live, name)
		}
	}
	if len(live) == 0 {
		w.stat(ctx, hist, w.anyName())
		return
	}
	name := live[w.rng.IntN(len(live))]
	data := w.payload()
	in := Input{Kind: OpPut, Name: name, SHA: sha256.Sum256(data)}

	opCtx, cancel := context.WithTimeout(ctx, OpTimeout)
	call := time.Now()
	id, err := w.client.Put(opCtx, name, data)
	ret := time.Now()
	cancel()

	var out Output
	switch {
	case err == nil:
		out = Output{OK: true, FileID: id}
	case isNameTaken(err) && w.failed[name]:
		// Maybe the reservation of an earlier failed Put, which the
		// model cannot see: no information. Dropping it can only miss a
		// violation, never report a false one.
		w.retire(name)
		return
	case isNameTaken(err):
		out = Output{NameTaken: true}
	case putFailedDefinitely(err):
		out = Output{Err: err.Error()} // failed without effect
	default:
		out = Output{Ambiguous: true, FileID: id, Err: err.Error()}
	}
	if err != nil && !out.NameTaken {
		w.failed[name] = true
		w.retire(name)
	}
	hist.Record(w.id, in, call, ret, out)
}

// retire keeps name from being Put for reuseDelay.
func (w *Worker) retire(name string) {
	w.retiredUntil[name] = w.now().Add(w.reuseDelay)
}

// payload returns random bytes of a random size in [0, MaxPayload].
func (w *Worker) payload() []byte {
	data := make([]byte, w.rng.IntN(MaxPayload+1))
	var word [8]byte
	for i := 0; i < len(data); i += len(word) {
		binary.LittleEndian.PutUint64(word[:], w.rng.Uint64())
		copy(data[i:], word[:])
	}
	return data
}

// stat Stats name and returns its answer. Only an answer (found or not
// found) is recorded: a Stat that failed carries no information.
func (w *Worker) stat(ctx context.Context, hist *History, name string) Output {
	opCtx, cancel := context.WithTimeout(ctx, OpTimeout)
	call := time.Now()
	id, err := w.client.Stat(opCtx, name)
	ret := time.Now()
	cancel()

	var out Output
	switch {
	case err == nil:
		out = Output{OK: true, FileID: id}
	case status.Code(err) == codes.NotFound:
		out = Output{NotFound: true}
	default:
		return Output{}
	}
	hist.Record(w.id, Input{Kind: OpStat, Name: name}, call, ret, out)
	return out
}

// delete Stats a name and, if it found a file, deletes it by ID.
func (w *Worker) delete(ctx context.Context, hist *History) {
	name := w.anyName()
	found := w.stat(ctx, hist, name)
	if !found.OK {
		return
	}

	opCtx, cancel := context.WithTimeout(ctx, OpTimeout)
	call := time.Now()
	err := w.client.Delete(opCtx, found.FileID)
	ret := time.Now()
	cancel()

	var out Output
	switch {
	case err == nil:
		out = Output{OK: true}
	case Classify(err):
		out = Output{Err: err.Error()} // failed without effect
	default:
		out = Output{Ambiguous: true, Err: err.Error()}
	}
	hist.Record(w.id, Input{Kind: OpDelete, Name: name, FileID: found.FileID}, call, ret, out)
}

// list Lists the run's namespace. Only a complete answer is recorded.
func (w *Worker) list(ctx context.Context, hist *History) {
	prefix := Prefix(w.seed)
	opCtx, cancel := context.WithTimeout(ctx, OpTimeout)
	call := time.Now()
	names, err := w.client.List(opCtx, prefix)
	ret := time.Now()
	cancel()

	if err != nil {
		return
	}
	hist.Record(w.id, Input{Kind: OpList, Prefix: prefix}, call, ret, Output{OK: true, Names: names})
}

// SDKClient is the Client of a real cluster: Put through the SDK's
// UploadReader, the rest through the metadata service's leader.
//
// Stat returns only the file ID: UploadReader commits files without a
// whole-file checksum (CommitFile gets none, CreateFile has no field for
// it) and FileInfo carries none, so there is no SHA to compare.
type SDKClient struct {
	sdk  *dfsclient.Client
	lc   *leaderclient.LeaderAwareClient
	meta pb_meta.MetadataServiceClient
}

var _ Client = (*SDKClient)(nil)

// listPageSize is the page size List asks for (the server's maximum).
const listPageSize = 1000

// NewSDKClient returns a Client that uploads with sdk and reaches the
// metadata leader through metaAddrs. Close it when done; sdk stays the
// caller's.
func NewSDKClient(ctx context.Context, sdk *dfsclient.Client, metaAddrs []string) (*SDKClient, error) {
	lc, err := leaderclient.New(ctx, metaAddrs, retry.DefaultPolicy())
	if err != nil {
		return nil, fmt.Errorf("chaos: %w", err)
	}
	return &SDKClient{sdk: sdk, lc: lc, meta: pb_meta.NewMetadataServiceClient(lc)}, nil
}

// Close closes the metadata connection.
func (c *SDKClient) Close() error { return c.lc.Close() }

// Put uploads data under name.
func (c *SDKClient) Put(ctx context.Context, name string, data []byte) (string, error) {
	res, err := c.sdk.UploadReader(ctx, bytes.NewReader(data), int64(len(data)), name, nil)
	if res == nil {
		return "", err
	}
	return res.FileID, err
}

// Stat returns the ID of the complete file under name.
func (c *SDKClient) Stat(ctx context.Context, name string) (string, error) {
	resp, err := c.meta.StatFile(ctx, &pb_meta.StatFileRequest{FileName: name})
	if err != nil {
		return "", err
	}
	return resp.GetFile().GetFileId(), nil
}

// Delete deletes the file with ID fileID.
func (c *SDKClient) Delete(ctx context.Context, fileID string) error {
	_, err := c.meta.DeleteFile(ctx, &pb_meta.DeleteFileRequest{FileId: fileID})
	return err
}

// List returns the names of the complete files under prefix, following
// pages until the last.
func (c *SDKClient) List(ctx context.Context, prefix string) ([]string, error) {
	var names []string
	token := ""
	for {
		resp, err := c.meta.ListFiles(ctx, &pb_meta.ListFilesRequest{Prefix: prefix, PageSize: listPageSize, PageToken: token})
		if err != nil {
			return nil, err
		}
		for _, f := range resp.GetFiles() {
			names = append(names, f.GetFileName())
		}
		if token = resp.GetNextPageToken(); token == "" {
			return names, nil
		}
	}
}
