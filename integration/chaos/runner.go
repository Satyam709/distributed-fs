//go:build chaos || integration

package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/metadata/fsm"
)

// Run shape.
const (
	// FaultPhase is how long the workload runs under faults.
	FaultPhase = 25 * time.Second
	// QuietTail is how long it runs on after every fault is healed.
	QuietTail = 5 * time.Second
	// ConvergeTimeout is how long, once the workload has stopped, the
	// cluster has to converge (see Invariants).
	ConvergeTimeout = 90 * time.Second
	// CheckTimeout bounds the linearizability check; running out of time
	// is a failure.
	CheckTimeout = 60 * time.Second
	// StatusPollInterval is how often the runner polls ClusterStatus for
	// the node liveness log.
	StatusPollInterval = 500 * time.Millisecond

	// One fault action every 2-4 s, healed 1-3 s later.
	minFaultInterval = 2 * time.Second
	maxFaultInterval = 4 * time.Second
	minHealAfter     = 1 * time.Second
	maxHealAfter     = 3 * time.Second
	// A slow link adds 200-800 ms.
	minSlowLink = 200 * time.Millisecond
	maxSlowLink = 800 * time.Millisecond

	// MinPutsOK and MinDefiniteOps are the floor a run's workload must
	// reach for its checks to mean anything (see CheckNonVacuous): a run
	// with no acknowledged Put, or only ambiguous operations, passes every
	// check vacuously. The SEEDS=1-20 acceptance minima were 86
	// acknowledged Puts and 1950 definite operations (isolate-leader); the
	// floor is far below them so it flags a broken workload or cluster,
	// not a slow seed.
	MinPutsOK      = 20
	MinDefiniteOps = 200

	// readyTimeout bounds the wait for a fresh cluster to have a leader
	// and every storage node alive.
	readyTimeout = 60 * time.Second
)

// OutRoot is where a failed run saves its history and fault log, in
// <scenario>-<seed>/; relative to the package directory under go test.
const OutRoot = "out"

// FaultKind is a kind of fault action.
type FaultKind string

// Fault kinds.
const (
	FaultKillStorage    FaultKind = "kill-storage"    // KillStorage, healed by RestartStorage
	FaultIsolateStorage FaultKind = "isolate-storage" // Isolate a storage node, healed by Heal
	FaultIsolateLeader  FaultKind = "isolate-leader"  // Isolate the metadata leader, healed by Heal
	FaultKillMeta       FaultKind = "kill-meta"       // KillMeta, healed by RestartMeta
	FaultSlowLink       FaultKind = "slow-link"       // SlowLink of 200-800 ms on any node, then removed
	FaultFlipByte       FaultKind = "flip-byte"       // FlipByte on a storage node; nothing to heal
)

// ScenarioNames are the scenarios, in the order they run by default.
var ScenarioNames = []string{"kill-storage", "isolate-storage", "isolate-leader", "kill-meta", "slow-link", "flip-byte", "mixed"}

// Scenarios maps each scenario to the fault kinds its actions draw from.
var Scenarios = map[string][]FaultKind{
	"kill-storage":    {FaultKillStorage},
	"isolate-storage": {FaultIsolateStorage},
	"isolate-leader":  {FaultIsolateLeader},
	"kill-meta":       {FaultKillMeta},
	"slow-link":       {FaultSlowLink},
	"flip-byte":       {FaultFlipByte},
	"mixed":           {FaultKillStorage, FaultIsolateStorage, FaultIsolateLeader, FaultKillMeta, FaultSlowLink, FaultFlipByte},
}

// SelectScenarios returns the scenario named name, or every scenario if
// name is empty.
func SelectScenarios(name string) ([]string, error) {
	if name == "" {
		return slices.Clone(ScenarioNames), nil
	}
	if _, ok := Scenarios[name]; !ok {
		return nil, fmt.Errorf("unknown scenario %q (want one of %s)", name, strings.Join(ScenarioNames, ", "))
	}
	return []string{name}, nil
}

// ParseSeeds parses a seed list: N, A-B (inclusive, A <= B) or a comma
// list of N.
func ParseSeeds(s string) ([]uint64, error) {
	s = strings.TrimSpace(s)
	if lo, hi, ok := strings.Cut(s, "-"); ok {
		a, errA := strconv.ParseUint(strings.TrimSpace(lo), 10, 64)
		b, errB := strconv.ParseUint(strings.TrimSpace(hi), 10, 64)
		if errA != nil || errB != nil || a > b {
			return nil, fmt.Errorf("bad seed range %q: want A-B with A <= B", s)
		}
		seeds := make([]uint64, 0, b-a+1)
		for n := a; n <= b; n++ {
			seeds = append(seeds, n)
		}
		return seeds, nil
	}
	var seeds []uint64
	for _, part := range strings.Split(s, ",") {
		n, err := strconv.ParseUint(strings.TrimSpace(part), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("bad seed %q in %q", part, s)
		}
		seeds = append(seeds, n)
	}
	return seeds, nil
}

// Result is the outcome of one run.
type Result struct {
	Scenario string
	Seed     uint64
	// Ops and Ambiguous count the recorded operations, and those of them
	// whose outcome is unknown.
	Ops, Ambiguous int
	// Faults counts the fault actions applied (refused ones excluded).
	Faults int
	// PutsOK counts the acknowledged Puts; Downloads is what
	// CheckDownloads verified.
	PutsOK    int
	Downloads Downloads
	// Flips counts the bytes flipped, FlipsLive those whose chunk was still
	// live at the end, the ones ReadFlippedReplicas read (Review Focus 4).
	Flips, FlipsLive int
	// Liveness is the share of the judged window of Guarantee 5 that the
	// FSM samples covered (see CheckNoFalseDeaths).
	Liveness float64
	// Check is the linearizability verdict.
	Check porcupine.CheckResult
	// Failures are the failed checks, one line each; empty if it passed.
	Failures []string
	// OutDir is where the history and fault log were saved, if it failed.
	OutDir   string
	Duration time.Duration
}

// Passed reports whether every check passed.
func (r Result) Passed() bool { return len(r.Failures) == 0 }

// Line is a one-line summary of r.
func (r Result) Line() string {
	verdict := "PASS"
	if !r.Passed() {
		verdict = "FAIL"
	}
	return fmt.Sprintf("%-16s seed=%-3d %s ops=%d ambiguous=%d puts_ok=%d faults=%d check=%s downloads=%d+%d flips_live=%d/%d liveness=%.1f%% %.1fs",
		r.Scenario, r.Seed, verdict, r.Ops, r.Ambiguous, r.PutsOK, r.Faults, r.Check,
		r.Downloads.Required, r.Downloads.Optional, r.FlipsLive, r.Flips, 100*r.Liveness, r.Duration.Seconds())
}

// Summary collects the results of several runs. With a path, each result
// is also appended to that file as soon as it is added, so the results of
// finished runs survive a test binary that times out (see make chaos).
type Summary struct {
	path string // file results are appended to; "" for none

	mu      sync.Mutex
	results []Result
	err     error // the first failed append
}

// NewSummary returns a summary that appends each result to path, creating
// its directory if need be.
func NewSummary(path string) *Summary { return &Summary{path: path} }

// Add records a result, appending it to the summary file if there is one.
func (s *Summary) Add(r Result) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.results = append(s.results, r)
	if s.path == "" {
		return
	}
	if err := appendFile(s.path, resultText(r)); err != nil && s.err == nil {
		s.err = err
	}
}

// Err returns the first error appending to the summary file, if any.
func (s *Summary) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Len returns the number of results.
func (s *Summary) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.results)
}

// String renders one line per run, failures with their reasons, and a
// count.
func (s *Summary) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b strings.Builder
	passed := 0
	for _, r := range s.results {
		b.WriteString(resultText(r))
		if r.Passed() {
			passed++
		}
	}
	fmt.Fprintf(&b, "chaos: %d/%d runs passed\n", passed, len(s.results))
	return b.String()
}

// resultText renders r's line and, if it failed, its failures and saved
// directory, indented.
func resultText(r Result) string {
	var b strings.Builder
	fmt.Fprintln(&b, r.Line())
	if r.Passed() {
		return b.String()
	}
	for _, f := range r.Failures {
		fmt.Fprintf(&b, "    %s\n", f)
	}
	if r.OutDir != "" {
		fmt.Fprintf(&b, "    saved: %s\n", r.OutDir)
	}
	return b.String()
}

// appendFile appends text to path, creating it and its directory.
func appendFile(path, text string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, werr := f.WriteString(text)
	return errors.Join(werr, f.Close())
}

// Run runs scenario with seed against a fresh cluster and fails the test
// if any check fails:
//
//  1. start the cluster;
//  2. start the workers;
//  3. run the fault loop for FaultPhase;
//  4. heal everything;
//  5. run the QuietTail;
//  6. stop the workers (each finishes its current op) and the node
//     liveness log Guarantee 5 is judged on;
//  7. check the history for linearizability (CheckTimeout), and that the
//     workload reached the floor of CheckNonVacuous;
//  8. check the invariants.
//
// A failed run saves its history and fault log under OutRoot, and the
// failure message names the directory and the make command that
// reproduces the run.
func Run(t *testing.T, scenario string, seed uint64) Result {
	t.Helper()
	return RunInto(t, scenario, seed, nil)
}

// RunInto is Run that also adds the result to sum (if not nil) before the
// test can fail.
func RunInto(t *testing.T, scenario string, seed uint64, sum *Summary) Result {
	t.Helper()
	kinds, ok := Scenarios[scenario]
	if !ok {
		t.Fatalf("chaos: unknown scenario %q", scenario)
	}
	r := newRun(scenario, seed, OutRoot, time.Now(), t.Logf)
	r.summary = sum
	ctx := context.Background()

	// 1. The cluster.
	c := StartCluster(t, seed)
	iv := NewInvariants(t, c, seed)
	if err := waitReady(ctx, iv.admin); err != nil {
		t.Fatalf("chaos %s seed %d: cluster not ready: %v", scenario, seed, err)
	}
	rng := rand.New(rand.NewPCG(seed, 0x5eed))
	in := NewInjector(c, rng, r.log.Logf)
	in.start = r.start // one clock for the whole fault log
	pinned, chunks, err := uploadPinned(ctx, t, c, seed)
	if err != nil {
		t.Fatalf("chaos %s seed %d: upload the pinned file: %v", scenario, seed, err)
	}
	iv.Pinned = &pinned
	in.PreferChunks(chunks)
	r.log.note("pinned file %s: %s, %d chunks", PinnedName(seed), pinned.FileID, len(chunks))
	status := NewStatusLog(r.start)
	stopPoller := r.pollStatus(iv.admin, status)
	defer stopPoller()
	sampled := NewDeathSampler(r.start, time.Now(), LivenessSampleInterval)
	stopSampler := r.sampleLiveness(c, sampled)
	defer stopSampler()

	// 2. The workers.
	stopWorkers := r.startWorkers(t, c)
	defer stopWorkers()

	// 3-5. Faults, heal, quiet tail.
	r.faultLoop(in, rng, kinds, FaultPhase)
	r.log.note("heal everything")
	if err := in.HealAll(); err != nil {
		r.failf("heal", "%v", err)
	}
	r.log.note("quiet tail")
	time.Sleep(QuietTail)

	// 6. Stop the workers, and the liveness log with them (R15): Guarantee
	// 5 is judged over the fault phase (FaultPhase) and the quiet tail
	// (QuietTail), nothing after. The checks below are no part of the
	// run, and the linearizability check, a few seconds of CPU in this
	// process, can starve heartbeats past FastLiveness's dead timeout on
	// a small machine.
	r.log.note("stop workers")
	stopWorkers()
	stopPoller()
	stopSampler()
	r.log.note("workers stopped")
	r.logLiveness(status, sampled)
	r.res.Liveness = sampled.Stats().Coverage()

	// 7. Linearizability, of a history that has something to judge.
	info := r.linearize()
	r.count()
	r.runChecks(ctx, []namedCheck{
		{"CheckNonVacuous", func(context.Context) error { return CheckNonVacuous(r.res) }},
	})

	// 8. Invariants.
	final, err := ExpectedState(r.hist)
	if err != nil {
		r.failf("expected state", "%v", err)
	}
	required, optional := 0, 0
	for _, e := range final {
		if e.Required != nil {
			required++
		}
		if len(e.Maybe) > 0 || len(e.Unknown) > 0 {
			optional++
		}
	}
	r.log.note("expected state: %d names must hold a file, %d may", required, optional)
	deadline := time.Now().Add(ConvergeTimeout)
	r.runChecks(ctx, []namedCheck{
		{"CheckDownloads", func(ctx context.Context) error {
			err := iv.CheckDownloads(ctx, final, deadline)
			r.res.Downloads = iv.Verified
			r.log.note("CheckDownloads verified %d required files, %d optional, %d empty names",
				iv.Verified.Required, iv.Verified.Optional, iv.Verified.Empty)
			return err
		}},
		// Review Focus 4: only a read finds a corrupt replica, so read the
		// flipped ones before replication must converge.
		{"ReadFlippedReplicas", func(ctx context.Context) error {
			live, n, err := iv.ReadFlippedReplicas(ctx, r.flips)
			r.res.Flips, r.res.FlipsLive = len(r.flips), live
			r.log.note("read %d replicas of the %d of %d flipped chunks still live", n, live, len(r.flips))
			if err == nil && live == 0 && needLiveFlip(kinds, len(r.flips)) {
				err = fmt.Errorf("no flipped replica was still live to check for repair (flips_live=0/%d)", len(r.flips))
			}
			return err
		}},
		{"CheckReplication", func(ctx context.Context) error { return iv.CheckReplication(ctx, deadline) }},
		{"CheckNoOrphans", func(ctx context.Context) error { return iv.CheckNoOrphans(ctx, deadline) }},
		{"CheckDeletesReclaimed", func(ctx context.Context) error { return iv.CheckDeletesReclaimed(ctx, deadline) }},
		{"CheckFlipsRepaired", func(ctx context.Context) error { return iv.CheckFlipsRepaired(ctx, r.flips, deadline) }},
	})
	faulted := map[string]bool{}
	for _, i := range in.EverFaulted(storageKind) {
		faulted[c.StorageNodeID(i)] = true
	}
	r.runChecks(ctx, []namedCheck{
		{"CheckNoFalseDeaths", func(ctx context.Context) error { return CheckNoFalseDeaths(ctx, status, sampled, faulted) }},
	})
	return r.finish(t, info)
}

// CheckNonVacuous checks that a run's workload reached the floor
// (MinPutsOK acknowledged Puts, MinDefiniteOps operations with a definite
// outcome) below which its checks judge too little to mean anything.
func CheckNonVacuous(res Result) error {
	var errs []error
	if res.PutsOK < MinPutsOK {
		errs = append(errs, fmt.Errorf("%d acknowledged Puts, want at least %d", res.PutsOK, MinPutsOK))
	}
	if definite := res.Ops - res.Ambiguous; definite < MinDefiniteOps {
		errs = append(errs, fmt.Errorf("%d definite operations (%d of %d ambiguous), want at least %d",
			definite, res.Ambiguous, res.Ops, MinDefiniteOps))
	}
	return errors.Join(errs...)
}

// needLiveFlip reports whether a run of kinds that flipped flips bytes must
// end with at least one flipped replica still live, for CheckFlipsRepaired
// to judge (Review Focus 4): always in a flip-only scenario, and in a mixed
// one once a byte was flipped.
func needLiveFlip(kinds []FaultKind, flips int) bool {
	if !slices.Contains(kinds, FaultFlipByte) {
		return false
	}
	return len(kinds) == 1 || flips > 0
}

// waitReady waits until the cluster has a raft leader and every storage
// node is alive.
func waitReady(ctx context.Context, admin pb_meta.AdminServiceClient) error {
	return pollUntil(ctx, time.Now().Add(readyTimeout), func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		defer cancel()
		resp, err := admin.ClusterStatus(ctx, &pb_meta.ClusterStatusRequest{})
		if err != nil {
			return err
		}
		alive := 0
		for _, n := range resp.GetStorageNodes() {
			if n.GetStatus() == "alive" {
				alive++
			}
		}
		if resp.GetRaft().GetLeaderId() == "" || alive < NumStorage {
			return fmt.Errorf("leader %q, %d of %d storage nodes alive", resp.GetRaft().GetLeaderId(), alive, NumStorage)
		}
		return nil
	})
}

// namedCheck is a named invariant check.
type namedCheck struct {
	name string
	fn   func(context.Context) error
}

// fataler is the part of testing.TB that finish needs.
type fataler interface {
	Helper()
	Fatalf(format string, args ...any)
	Logf(format string, args ...any)
}

// run is the state of one scenario run.
type run struct {
	scenario string
	seed     uint64
	outRoot  string
	start    time.Time
	log      *faultLog
	hist     *History
	// flips are the bytes the fault loop flipped (Review Focus 4).
	flips   []Flip
	res     Result
	summary *Summary
}

func newRun(scenario string, seed uint64, outRoot string, start time.Time, logf func(string, ...any)) *run {
	return &run{
		scenario: scenario,
		seed:     seed,
		outRoot:  outRoot,
		start:    start,
		log:      &faultLog{start: start, logf: logf},
		hist:     &History{},
		res:      Result{Scenario: scenario, Seed: seed},
	}
}

// failf records a failed check.
func (r *run) failf(name, format string, args ...any) {
	line := name + ": " + fmt.Sprintf(format, args...)
	r.res.Failures = append(r.res.Failures, line)
	r.log.note("FAILED %s", line)
}

// runChecks runs checks in order, recording each failure.
func (r *run) runChecks(ctx context.Context, checks []namedCheck) {
	for _, c := range checks {
		r.log.note("%s", c.name)
		began := time.Now()
		if err := c.fn(ctx); err != nil {
			r.failf(c.name, "%v", err)
			continue
		}
		r.log.note("%s passed in %.1fs", c.name, time.Since(began).Seconds())
	}
}

// linearize checks the history for linearizability, recording a failure
// unless it is linearizable, and returns the checker's info for the
// visualization.
func (r *run) linearize() porcupine.LinearizationInfo {
	ops := r.hist.Operations()
	r.log.note("linearizability check of %d ops", len(ops))
	began := time.Now()
	res, info := porcupine.CheckOperationsVerbose(Model(), ops, CheckTimeout)
	r.res.Check = res
	switch res {
	case porcupine.Ok:
		r.log.note("linearizable (%.1fs)", time.Since(began).Seconds())
	case porcupine.Unknown:
		r.failf("linearizability", "check of %d ops timed out after %v", len(ops), CheckTimeout)
	default:
		r.failf("linearizability", "history of %d ops is not linearizable (see history.html)", len(ops))
	}
	return info
}

// count sets the result's operation counts from the history.
func (r *run) count() {
	r.res.Ops, r.res.Ambiguous, r.res.PutsOK = 0, 0, 0
	for _, op := range r.hist.Operations() {
		r.res.Ops++
		out := op.Output.(Output)
		switch {
		case out.Ambiguous:
			r.res.Ambiguous++
		case out.OK && op.Input.(Input).Kind == OpPut:
			r.res.PutsOK++
		}
	}
}

// finish completes the result and, if a check failed, saves the history
// and fault log and fails the test with a message that names the seed,
// the make command reproducing the run and the saved files.
func (r *run) finish(tb fataler, info porcupine.LinearizationInfo) Result {
	tb.Helper()
	r.count()
	r.res.Duration = time.Since(r.start)
	if r.res.Passed() {
		tb.Logf("chaos: %s", r.res.Line())
		if r.summary != nil {
			r.summary.Add(r.res)
		}
		return r.res
	}

	dir, saveErr := r.save(info)
	r.res.OutDir = dir
	if r.summary != nil {
		r.summary.Add(r.res)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "chaos %s seed %d failed:\n", r.scenario, r.seed)
	for _, f := range r.res.Failures {
		fmt.Fprintf(&b, "  - %s\n", f)
	}
	fmt.Fprintf(&b, "reproduce: make chaos SEED=%d SCENARIO=%s\n", r.seed, r.scenario)
	if saveErr != nil {
		fmt.Fprintf(&b, "saving the history and fault log to %s failed: %v", dir, saveErr)
	} else {
		fmt.Fprintf(&b, "history and fault log: %s", dir)
	}
	tb.Fatalf("%s", b.String())
	return r.res
}

// save writes the history (JSON and visualization), the fault log and the
// failures to outRoot/<scenario>-<seed>/ and returns that directory as an
// absolute path.
func (r *run) save(info porcupine.LinearizationInfo) (string, error) {
	dir := filepath.Join(r.outRoot, fmt.Sprintf("%s-%d", r.scenario, r.seed))
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	if err := os.RemoveAll(dir); err != nil {
		return dir, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return dir, err
	}
	var errs []error
	errs = append(errs, r.hist.Save(filepath.Join(dir, "history.json"), info))
	errs = append(errs, os.WriteFile(filepath.Join(dir, "faults.log"), []byte(r.log.String()), 0o644))
	errs = append(errs, os.WriteFile(filepath.Join(dir, "failures.txt"), []byte(strings.Join(r.res.Failures, "\n")+"\n"), 0o644))
	return dir, errors.Join(errs...)
}

// startWorkers starts NumWorkers workers, each with its own SDK client,
// recording into r.hist. The returned function stops them, letting each
// finish its current op, and waits; it may be called more than once.
func (r *run) startWorkers(t *testing.T, c *Cluster) (stop func()) {
	t.Helper()
	var wg sync.WaitGroup
	var workers []*Worker
	reuse := c.NameReuseDelay()
	r.log.note("a name whose Put failed may be Put again after %v", reuse)
	for k := range NumWorkers {
		ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
		cl, err := NewSDKClient(ctx, c.NewClient(t), c.MetaAddrs())
		cancel()
		if err != nil {
			for _, w := range workers {
				w.Stop()
			}
			wg.Wait()
			t.Fatalf("chaos: worker %d: %v", k, err)
		}
		t.Cleanup(func() { _ = cl.Close() })
		w := NewWorker(k, r.seed, cl, reuse)
		workers = append(workers, w)
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.Run(context.Background(), r.hist)
		}()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for _, w := range workers {
				w.Stop()
			}
			wg.Wait()
		})
	}
}

// pollStatus polls ClusterStatus every StatusPollInterval into status,
// logging its events, until the returned function is called (which may
// be called more than once). A failed poll is logged and counted (see
// StatusLog.PollFailed): the leader may be down or changing.
func (r *run) pollStatus(admin pb_meta.AdminServiceClient, status *StatusLog) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(StatusPollInterval)
		defer ticker.Stop()
		for {
			pollCtx, pollCancel := context.WithTimeout(ctx, 2*StatusPollInterval)
			resp, err := admin.ClusterStatus(pollCtx, &pb_meta.ClusterStatusRequest{})
			pollCancel()
			if err == nil {
				for _, ev := range status.Observe(resp) {
					r.log.Logf("%s", ev)
				}
			} else if ctx.Err() == nil {
				status.PollFailed()
				r.log.Logf("status poll failed: %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

// sampleLiveness samples the storage node statuses in the running
// metadata nodes' FSMs every LivenessSampleInterval into s, logging each
// death it sees, until the returned function is called (which may be
// called more than once); that closes s's window.
func (r *run) sampleLiveness(c *Cluster, s *DeathSampler) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(LivenessSampleInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				s.Finish(time.Now())
				return
			case <-ticker.C:
			}
			fsms := c.RunningMetaFSMs()
			var nodes []fsm.NodeEntry
			for _, f := range fsms {
				nodes = append(nodes, f.GetAllNodes()...)
			}
			for _, d := range s.Sample(time.Now(), nodes, len(fsms) > 0) {
				r.log.Logf("status [%8.3fs] FSM sample: storage node %s dead (marked at %.3fs)",
					d.At.Seconds(), d.NodeID, d.MarkedAt.Sub(r.start).Seconds())
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

// logLiveness logs how well the two node liveness observers covered the
// judged window.
func (r *run) logLiveness(status *StatusLog, sampled *DeathSampler) {
	ok, failed := status.Polls()
	st := sampled.Stats()
	r.log.note("liveness: %d ClusterStatus polls ok, %d failed; %d FSM samples ok, %d failed, covering %.1f%% of %.1fs (longest gap %v)",
		ok, failed, st.OK, st.Failed, 100*st.Coverage(), st.Window.Seconds(), st.LongestGap.Round(time.Millisecond))
}

// heal is a pending heal of a fault action.
type heal struct {
	at time.Time
	fn func() error
}

// faultLoop applies one fault action, drawn from kinds, every
// minFaultInterval-maxFaultInterval, each healed minHealAfter-maxHealAfter
// later, for d. Heals still pending at the end are left to HealAll. It
// runs on the calling goroutine.
func (r *run) faultLoop(in *Injector, rng *rand.Rand, kinds []FaultKind, d time.Duration) {
	end := time.Now().Add(d)
	next := time.Now().Add(randDuration(rng, minFaultInterval, maxFaultInterval))
	var pending []heal
	for {
		wake := next
		if len(pending) > 0 && pending[0].at.Before(wake) {
			wake = pending[0].at
		}
		if wake.After(end) {
			time.Sleep(time.Until(end))
			return
		}
		time.Sleep(time.Until(wake))

		now := time.Now()
		for len(pending) > 0 && !pending[0].at.After(now) {
			_ = pending[0].fn() // logged by the injector
			pending = pending[1:]
		}
		if next.After(now) {
			continue
		}
		next = now.Add(randDuration(rng, minFaultInterval, maxFaultInterval))
		kind := kinds[rng.IntN(len(kinds))]
		fn, err := r.apply(in, rng, kind)
		if err != nil {
			continue // logged by the injector (or apply)
		}
		r.res.Faults++
		if fn != nil {
			pending = append(pending, heal{at: now.Add(randDuration(rng, minHealAfter, maxHealAfter)), fn: fn})
			slices.SortStableFunc(pending, func(a, b heal) int { return a.at.Compare(b.at) })
		}
	}
}

// apply applies one fault action of kind and returns its heal, nil if it
// needs none.
func (r *run) apply(in *Injector, rng *rand.Rand, kind FaultKind) (func() error, error) {
	switch kind {
	case FaultKillStorage:
		i := rng.IntN(NumStorage)
		return func() error { return in.RestartStorage(i) }, in.KillStorage(i)
	case FaultIsolateStorage:
		i := rng.IntN(NumStorage)
		return func() error { return in.Heal(storageKind, i) }, in.Isolate(storageKind, i)
	case FaultIsolateLeader:
		i := in.LeaderIndex()
		if i < 0 {
			r.log.note("isolate leader skipped: no leader")
			return nil, errors.New("no leader")
		}
		return func() error { return in.Heal(metaKind, i) }, in.Isolate(metaKind, i)
	case FaultKillMeta:
		i := rng.IntN(NumMeta)
		return func() error { return in.RestartMeta(i) }, in.KillMeta(i)
	case FaultSlowLink:
		kind, i := metaKind, rng.IntN(NumMeta+NumStorage)
		if i >= NumMeta {
			kind, i = storageKind, i-NumMeta
		}
		d := randDuration(rng, minSlowLink, maxSlowLink)
		// Removing the delay with SlowLink(0), not Heal, leaves an
		// isolation of the same node (mixed) to its own heal.
		return func() error { return in.SlowLink(kind, i, 0) }, in.SlowLink(kind, i, d)
	case FaultFlipByte:
		i := in.FlipTarget()
		id, err := in.FlipByte(i)
		if err == nil {
			r.flips = append(r.flips, Flip{Node: i, ChunkID: id})
		}
		return nil, err
	}
	return nil, fmt.Errorf("chaos: unknown fault kind %q", kind)
}

// randDuration returns a duration uniform in [lo, hi].
func randDuration(rng *rand.Rand, lo, hi time.Duration) time.Duration {
	return lo + time.Duration(rng.Int64N(int64(hi-lo)+1))
}

// faultLog is the run's log of fault actions, status events and phases:
// kept for saving and passed on to the test log.
type faultLog struct {
	start time.Time
	logf  func(string, ...any)

	mu    sync.Mutex
	lines []string
}

// Logf adds a line.
func (l *faultLog) Logf(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	l.mu.Lock()
	l.lines = append(l.lines, line)
	l.mu.Unlock()
	l.logf("%s", line)
}

// note adds a runner line, stamped with the time since the run started.
func (l *faultLog) note(format string, args ...any) {
	l.Logf("run   [%8.3fs] "+format, append([]any{time.Since(l.start).Seconds()}, args...)...)
}

func (l *faultLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n") + "\n"
}
