//go:build chaos || integration

package chaos

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestClassify(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		definite bool
	}{
		{"nil", nil, false},
		{"invalid argument", status.Error(codes.InvalidArgument, "bad"), true},
		{"already exists", status.Error(codes.AlreadyExists, "taken"), true},
		{"not found", status.Error(codes.NotFound, "gone"), true},
		{"wrapped not found", fmt.Errorf("stat: %w", status.Error(codes.NotFound, "gone")), true},
		{"name taken", fmt.Errorf("dfsclient: %w", dfsclient.ErrNameTaken), true},
		{"unavailable", status.Error(codes.Unavailable, "down"), false},
		{"deadline exceeded", status.Error(codes.DeadlineExceeded, "slow"), false},
		{"aborted", status.Error(codes.Aborted, "retry"), false},
		{"internal", status.Error(codes.Internal, "oops"), false},
		{"failed precondition", status.Error(codes.FailedPrecondition, "not leader"), false},
		{"context deadline", context.DeadlineExceeded, false},
		{"context canceled", fmt.Errorf("upload: %w", context.Canceled), false},
		{"plain upload failure", errors.New("upload: chunk 3 failed on every replica"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.definite, Classify(tc.err))
		})
	}
}

func TestNames(t *testing.T) {
	assert.Equal(t, "chaos/7/", Prefix(7))
	assert.Equal(t, "chaos/7/w2-n5", Name(7, 2, 5))
}

// fakeClient is a Client whose answers are scripted by name. It cancels
// the run once it has served limit ops. Its clock, which a Worker may run
// on, advances one second per op.
type fakeClient struct {
	mu     sync.Mutex
	limit  int
	cancel context.CancelFunc
	served int
	clock  time.Time

	// putErr, if set, answers a Put of name with its error.
	putErr map[string]error
	puts   []string // names Put, in order
	nextID int
}

func (f *fakeClient) tick() {
	f.clock = f.clock.Add(time.Second)
	f.served++
	if f.served >= f.limit {
		f.cancel()
	}
}

func (f *fakeClient) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.clock
}

func (f *fakeClient) Put(_ context.Context, name string, _ []byte) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tick()
	f.puts = append(f.puts, name)
	f.nextID++
	id := fmt.Sprintf("id-%d", f.nextID)
	if err, ok := f.putErr[name]; ok {
		return id, err
	}
	return id, nil
}

func (f *fakeClient) Stat(_ context.Context, name string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tick()
	return "", status.Errorf(codes.NotFound, "no %s", name)
}

func (f *fakeClient) Delete(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tick()
	return nil
}

func (f *fakeClient) List(context.Context, string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tick()
	return nil, nil
}

func TestWorker_RetiresNameAfterFailedPut(t *testing.T) {
	const seed, k = 3, 1
	unavailable := Name(seed, k, 0)
	invalid := Name(seed, k, 1)
	taken := Name(seed, k, 2)
	// A retried CommitFile can meet its own file deleted by another
	// worker: NotFound, or ErrUploadExpired wrapping it, after the Put took
	// effect. Both are ambiguous for a Put.
	notFound := Name(seed, k, 3)
	expired := Name(seed, k, 4)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fc := &fakeClient{
		limit:  400,
		cancel: cancel,
		putErr: map[string]error{
			unavailable: fmt.Errorf("upload: %w", status.Error(codes.Unavailable, "leader isolated")),
			invalid:     status.Error(codes.InvalidArgument, "bad"),
			taken:       fmt.Errorf("upload: %w", dfsclient.ErrNameTaken),
			notFound:    fmt.Errorf("upload: CommitFile failed: %w", status.Error(codes.NotFound, "file deleted")),
			expired: fmt.Errorf("%w: CommitFile: %w", dfsclient.ErrUploadExpired,
				status.Error(codes.NotFound, "file deleted")),
		},
	}
	var hist History
	NewWorker(k, seed, fc, time.Hour).Run(ctx, &hist)

	count := map[string]int{}
	for _, name := range fc.puts {
		count[name]++
		assert.True(t, strings.HasPrefix(name, fmt.Sprintf("chaos/%d/w%d-n", seed, k)), "Put of a name it does not own: %s", name)
	}
	assert.Equal(t, 1, count[unavailable], "an ambiguously failed Put retires its name")
	assert.Equal(t, 1, count[invalid], "a definitely failed Put retires its name")
	assert.Equal(t, 1, count[notFound], "a Put failing NotFound retires its name")
	assert.Equal(t, 1, count[expired], "a Put failing ErrUploadExpired retires its name")
	assert.Greater(t, count[taken], 1, "NameTaken does not retire the name")

	// The history says what happened: ambiguous, never failed.
	var sawAmbiguous, sawFailed, sawTaken bool
	sawNotFound := map[string]bool{}
	for _, op := range hist.Operations() {
		in, out := op.Input.(Input), op.Output.(Output)
		assert.Equal(t, k, op.ClientId)
		if in.Kind != OpPut {
			continue
		}
		switch in.Name {
		case unavailable:
			sawAmbiguous = true
			assert.True(t, out.Ambiguous, "%+v", out)
			assert.False(t, out.OK)
		case notFound, expired:
			sawNotFound[in.Name] = true
			assert.True(t, out.Ambiguous, "%s: %+v", in.Name, out)
			assert.False(t, out.OK || out.NameTaken, "%+v", out)
		case invalid:
			sawFailed = true
			assert.False(t, out.Ambiguous || out.OK || out.NameTaken, "%+v", out)
		case taken:
			sawTaken = true
			assert.True(t, out.NameTaken, "%+v", out)
			assert.False(t, out.Ambiguous)
		}
	}
	assert.True(t, sawAmbiguous && sawFailed && sawTaken)
	assert.Len(t, sawNotFound, 2)
}

func TestWorker_MixAndScope(t *testing.T) {
	const seed, k = 9, 2
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sc := &scopeClient{fakeClient: fakeClient{limit: 1500, cancel: cancel}}
	var hist History
	NewWorker(k, seed, sc, time.Hour).Run(ctx, &hist)

	sc.mu.Lock()
	defer sc.mu.Unlock()
	// Reads range over every worker's names, and only those.
	owners := map[string]bool{}
	for _, name := range sc.stats {
		var w, i int
		_, err := fmt.Sscanf(name, Prefix(seed)+"w%d-n%d", &w, &i)
		require.NoError(t, err, name)
		require.Less(t, w, NumWorkers)
		require.Less(t, i, NamesPerWorker)
		owners[fmt.Sprint(w)] = true
	}
	assert.Len(t, owners, NumWorkers, "Stat reaches every worker's names")
	for _, p := range sc.prefixes {
		assert.Equal(t, Prefix(seed), p)
	}

	// Weights Put 40, Stat 30, Delete 15, List 15; every name is found, so
	// each Delete also records its Stat: 115 records per 100 picks.
	kinds := map[OpKind]int{}
	for _, op := range hist.Operations() {
		kinds[op.Input.(Input).Kind]++
	}
	total := float64(len(hist.Operations()))
	assert.InDelta(t, 40.0/115, float64(kinds[OpPut])/total, 0.04)
	assert.InDelta(t, 45.0/115, float64(kinds[OpStat])/total, 0.04)
	assert.InDelta(t, 15.0/115, float64(kinds[OpDelete])/total, 0.03)
	assert.InDelta(t, 15.0/115, float64(kinds[OpList])/total, 0.03)
}

// scopeClient finds every name and records what was asked.
type scopeClient struct {
	fakeClient
	stats    []string
	prefixes []string
}

func (s *scopeClient) Stat(_ context.Context, name string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tick()
	s.stats = append(s.stats, name)
	return "id-" + name, nil
}

func (s *scopeClient) List(_ context.Context, prefix string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tick()
	s.prefixes = append(s.prefixes, prefix)
	return nil, nil
}

func TestWorker_StopFinishesCurrentOp(t *testing.T) {
	fc := &fakeClient{limit: 50}
	w := NewWorker(0, 5, fc, time.Hour)
	fc.cancel = w.Stop // called from inside the 50th op
	var hist History
	done := make(chan struct{})
	go func() {
		w.Run(context.Background(), &hist)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after Stop")
	}
	fc.mu.Lock()
	served := fc.served
	fc.mu.Unlock()
	// A Delete is a Stat and a Delete: Stop may land between them.
	assert.LessOrEqual(t, served, 51, "Run kept going after Stop")
	for _, op := range hist.Operations() {
		assert.False(t, op.Output.(Output).Ambiguous, "an op stopped by Stop is not cut short: %v", op)
	}
}

// scriptClient answers the successive Puts of a name with script[name]
// in turn (nil: success), then falls back to fakeClient, and records
// when each Put was made.
type scriptClient struct {
	fakeClient
	script map[string][]error
	putAt  map[string][]time.Time
}

func (c *scriptClient) Put(_ context.Context, name string, _ []byte) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tick()
	if c.putAt == nil {
		c.putAt = map[string][]time.Time{}
	}
	n := len(c.putAt[name])
	c.putAt[name] = append(c.putAt[name], c.clock)
	c.nextID++
	id := fmt.Sprintf("id-%d", c.nextID)
	if n < len(c.script[name]) {
		return id, c.script[name][n]
	}
	if err, ok := c.putErr[name]; ok {
		return id, err
	}
	return id, nil
}

// runScripted runs worker k against sc, on sc's clock, until sc's limit.
func runScripted(k int, seed uint64, sc *scriptClient, reuse time.Duration) *History {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sc.cancel = cancel
	w := NewWorker(k, seed, sc, reuse)
	w.now = sc.now
	var hist History
	w.Run(ctx, &hist)
	return &hist
}

// putsOf returns the recorded Put outputs of name, in order.
func putsOf(h *History, name string) []Output {
	var outs []Output
	for _, op := range h.Operations() {
		if in := op.Input.(Input); in.Kind == OpPut && in.Name == name {
			outs = append(outs, op.Output.(Output))
		}
	}
	return outs
}

var (
	errLeaderDown = fmt.Errorf("upload: %w", status.Error(codes.Unavailable, "leader isolated"))
	errTaken      = fmt.Errorf("upload: %w", dfsclient.ErrNameTaken)
)

func TestWorker_ReusesNameAfterDelay(t *testing.T) {
	const seed, k, reuse = 4, 0, 30 * time.Second
	name := Name(seed, k, 0)
	sc := &scriptClient{
		fakeClient: fakeClient{limit: 2000},
		script:     map[string][]error{name: {errLeaderDown}},
	}
	hist := runScripted(k, seed, sc, reuse)

	at := sc.putAt[name]
	require.GreaterOrEqual(t, len(at), 2, "the name is Put again once the delay is over")
	assert.GreaterOrEqual(t, at[1].Sub(at[0]), reuse, "not before the delay")
	outs := putsOf(hist, name)
	assert.True(t, outs[0].Ambiguous, "%+v", outs[0])
	assert.True(t, outs[1].OK, "%+v", outs[1])
}

func TestWorker_NameTakenAfterFailureIsDropped(t *testing.T) {
	const seed, k, reuse = 4, 0, 30 * time.Second
	failed, healthy := Name(seed, k, 0), Name(seed, k, 1)
	sc := &scriptClient{
		fakeClient: fakeClient{limit: 3000, putErr: map[string]error{healthy: errTaken}},
		// A leftover reservation answers NameTaken twice, then is gone.
		script: map[string][]error{failed: {errLeaderDown, errTaken, errTaken, nil}},
	}
	hist := runScripted(k, seed, sc, reuse)

	// The failed name: each NameTaken is dropped and retires it again.
	at := sc.putAt[failed]
	require.GreaterOrEqual(t, len(at), 4)
	for i := 1; i < 4; i++ {
		assert.GreaterOrEqual(t, at[i].Sub(at[i-1]), reuse, "Put %d came before the delay", i)
	}
	outs := putsOf(hist, failed)
	require.GreaterOrEqual(t, len(outs), 2)
	assert.True(t, outs[0].Ambiguous, "%+v", outs[0])
	assert.True(t, outs[1].OK, "the NameTakens in between are not recorded: %+v", outs[1])
	for _, out := range outs {
		assert.False(t, out.NameTaken, "a NameTaken on a once-failed name is recorded")
	}

	// A never-failed name: every NameTaken is recorded, none retires it.
	outs = putsOf(hist, healthy)
	assert.Len(t, outs, len(sc.putAt[healthy]))
	for _, out := range outs {
		assert.True(t, out.NameTaken, "%+v", out)
	}
	at = sc.putAt[healthy]
	require.GreaterOrEqual(t, len(at), 2)
	minGap := at[1].Sub(at[0])
	for i := 2; i < len(at); i++ {
		minGap = min(minGap, at[i].Sub(at[i-1]))
	}
	assert.Less(t, minGap, reuse, "a NameTaken on a never-failed name retires it")
}
