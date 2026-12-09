//go:build chaos || integration

package chaos

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/console"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseSeeds(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want []uint64
	}{
		{"7", []uint64{7}},
		{"1-3", []uint64{1, 2, 3}},
		{"5-5", []uint64{5}},
		{"1,4,9", []uint64{1, 4, 9}},
		{" 2 , 3 ", []uint64{2, 3}},
	} {
		got, err := ParseSeeds(tc.in)
		require.NoError(t, err, tc.in)
		assert.Equal(t, tc.want, got, tc.in)
	}
	for _, bad := range []string{"", "x", "3-1", "1-", "-2", "1,,2", "1-2-3", "-1"} {
		_, err := ParseSeeds(bad)
		assert.Error(t, err, "%q", bad)
	}
}

func TestScenarios(t *testing.T) {
	assert.Equal(t, []string{"kill-storage", "isolate-storage", "isolate-leader", "kill-meta", "slow-link", "flip-byte", "mixed"}, ScenarioNames)
	for _, name := range ScenarioNames {
		assert.NotEmpty(t, Scenarios[name], name)
	}
	assert.Len(t, Scenarios, len(ScenarioNames))
	assert.ElementsMatch(t, []FaultKind{FaultKillStorage, FaultIsolateStorage, FaultIsolateLeader, FaultKillMeta, FaultSlowLink, FaultFlipByte}, Scenarios["mixed"])

	got, err := SelectScenarios("")
	require.NoError(t, err)
	assert.Equal(t, ScenarioNames, got)
	got, err = SelectScenarios("isolate-leader")
	require.NoError(t, err)
	assert.Equal(t, []string{"isolate-leader"}, got)
	_, err = SelectScenarios("nope")
	assert.Error(t, err)

	// make chaos loops over its own copy of the list.
	mk, err := os.ReadFile("../../Makefile")
	require.NoError(t, err)
	var listed []string
	for _, line := range strings.Split(string(mk), "\n") {
		if rest, ok := strings.CutPrefix(line, "CHAOS_SCENARIOS :="); ok {
			listed = strings.Fields(rest)
		}
	}
	assert.Equal(t, ScenarioNames, listed, "the Makefile's CHAOS_SCENARIOS")
}

func TestSummary_AppendsEachResult(t *testing.T) {
	path := filepath.Join(t.TempDir(), "out", "summary.txt")
	s := NewSummary(path)
	s.Add(Result{Scenario: "kill-meta", Seed: 1, Liveness: 0.995})
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Regexp(t, `^kill-meta +seed=1 +PASS `, string(raw), "appended as soon as it is added")
	assert.Contains(t, string(raw), " liveness=99.5% ", "the FSM samples' coverage of the judged window")

	s.Add(Result{Scenario: "mixed", Seed: 2, Failures: []string{"stub: broke"}, OutDir: "/x"})
	raw, err = os.ReadFile(path)
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	require.Len(t, lines, 4)
	assert.Regexp(t, `^mixed +seed=2 +FAIL `, lines[1])
	assert.Equal(t, "    stub: broke", lines[2])
	assert.Equal(t, "    saved: /x", lines[3])
	require.NoError(t, s.Err())
	assert.Contains(t, s.String(), "chaos: 1/2 runs passed")
}

// recordingTB records a Fatalf instead of failing the test.
type recordingTB struct {
	fatal []string
	logs  []string
}

func (r *recordingTB) Helper() {}
func (r *recordingTB) Fatalf(format string, args ...any) {
	r.fatal = append(r.fatal, fmt.Sprintf(format, args...))
}
func (r *recordingTB) Logf(format string, args ...any) {
	r.logs = append(r.logs, fmt.Sprintf(format, args...))
}

func TestRunner_FailureMessageNamesSeed(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("chaos/7/w0-n0", shaA), Output{OK: true, FileID: "A"})
	s.add(1, statIn("chaos/7/w0-n0"), Output{OK: true, FileID: "A"})

	root := t.TempDir()
	r := newRun("kill-storage", 7, root, time.Now(), t.Logf)
	r.hist = &s.h
	r.log.Logf("chaos [   1.000s] kill storage 3")

	r.runChecks(context.Background(), []namedCheck{
		{"passing", func(context.Context) error { return nil }},
		{"stub", func(context.Context) error { return errors.New("stub violation") }},
	})
	require.Len(t, r.res.Failures, 1)

	tb := &recordingTB{}
	res := r.finish(tb, r.linearize())
	require.Len(t, tb.fatal, 1, "a failed check fails the test")
	msg := tb.fatal[0]
	dir := filepath.Join(root, "kill-storage-7")
	assert.Contains(t, msg, "make chaos SEED=7 SCENARIO=kill-storage")
	assert.Contains(t, msg, dir)
	assert.Contains(t, msg, "stub: stub violation")
	assert.Equal(t, dir, res.OutDir)

	for _, f := range []string{"history.json", "history.html", "faults.log", "failures.txt"} {
		_, err := os.Stat(filepath.Join(dir, f))
		assert.NoError(t, err, f)
	}
	faults, err := os.ReadFile(filepath.Join(dir, "faults.log"))
	require.NoError(t, err)
	assert.Contains(t, string(faults), "kill storage 3")

	// A run whose checks pass saves nothing and does not fail.
	ok := newRun("mixed", 8, root, time.Now(), t.Logf)
	ok.hist = &s.h
	ok.runChecks(context.Background(), []namedCheck{{"passing", func(context.Context) error { return nil }}})
	tb = &recordingTB{}
	ok.finish(tb, ok.linearize())
	assert.Empty(t, tb.fatal)
	_, err = os.Stat(filepath.Join(root, "mixed-8"))
	assert.True(t, os.IsNotExist(err))
}

func TestRunner_LinearizabilityViolationFails(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("chaos/9/w0-n0", shaA), Output{OK: true, FileID: "A"})
	s.add(1, statIn("chaos/9/w0-n0"), Output{NotFound: true}) // stale read
	r := newRun("mixed", 9, t.TempDir(), time.Now(), t.Logf)
	r.hist = &s.h
	tb := &recordingTB{}
	r.finish(tb, r.linearize())
	require.Len(t, tb.fatal, 1)
	assert.Contains(t, tb.fatal[0], "linearizability")
	assert.Contains(t, tb.fatal[0], "make chaos SEED=9 SCENARIO=mixed")
}

// expectOf builds the expected state of a sequential history.
func expectOf(t *testing.T, s *seqHistory) map[string]Expected {
	t.Helper()
	exp, err := ExpectedState(&s.h)
	require.NoError(t, err)
	return exp
}

func TestExpectedState(t *testing.T) {
	const n = "chaos/1/w0-n0"
	t.Run("an acknowledged put is required", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaA), Output{OK: true, FileID: "A"})
		e := expectOf(t, s)[n]
		require.NotNil(t, e.Required)
		assert.Equal(t, File{FileID: "A", SHA: shaA}, *e.Required)
	})
	t.Run("a definite delete removes it", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaA), Output{OK: true, FileID: "A"})
		s.add(0, deleteIn(n, "A"), Output{OK: true})
		e := expectOf(t, s)[n]
		assert.Nil(t, e.Required)
		assert.Empty(t, e.Maybe)
		assert.True(t, e.Gone["A"])
	})
	t.Run("an ambiguous delete makes it optional", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaA), Output{OK: true, FileID: "A"})
		s.add(0, deleteIn(n, "A"), Output{Ambiguous: true})
		e := expectOf(t, s)[n]
		assert.Nil(t, e.Required)
		assert.Equal(t, []File{{FileID: "A", SHA: shaA}}, e.Maybe)
	})
	t.Run("an ambiguous put is optional", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaB), Output{Ambiguous: true, FileID: "B"})
		e := expectOf(t, s)[n]
		assert.Nil(t, e.Required)
		assert.Equal(t, []File{{FileID: "B", SHA: shaB}}, e.Maybe)
	})
	t.Run("an ambiguous put a stat saw is required", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaB), Output{Ambiguous: true, FileID: "B"})
		s.add(1, statIn(n), Output{OK: true, FileID: "B"})
		e := expectOf(t, s)[n]
		require.NotNil(t, e.Required)
		assert.Equal(t, "B", e.Required.FileID)
	})
	t.Run("an unknown id is pinned by a stat", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaA), Output{OK: true, FileID: "A"})
		s.add(0, deleteIn(n, "A"), Output{OK: true})
		s.add(0, putIn(n, shaB), Output{Ambiguous: true})
		s.add(1, statIn(n), Output{OK: true, FileID: "C"})
		e := expectOf(t, s)[n]
		require.NotNil(t, e.Required)
		assert.Equal(t, File{FileID: "C", SHA: shaB}, *e.Required)
		assert.Nil(t, e.Unknown)
	})
	t.Run("an unpinned unknown id stays optional", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaB), Output{Ambiguous: true})
		e := expectOf(t, s)[n]
		assert.Nil(t, e.Required)
		assert.Equal(t, [][32]byte{shaB}, e.Unknown)
	})
	t.Run("a pinned then deleted unknown id is gone", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaB), Output{Ambiguous: true})
		s.add(1, statIn(n), Output{OK: true, FileID: "C"})
		s.add(1, deleteIn(n, "C"), Output{OK: true})
		e := expectOf(t, s)[n]
		assert.Nil(t, e.Required)
		assert.Nil(t, e.Unknown)
		assert.True(t, e.Gone["C"])
	})
	t.Run("a reused name: several unknown-id puts", func(t *testing.T) {
		// Two ambiguous Puts that never learned their IDs (the name was
		// retired and later Put again): a Stat-found file may be either's.
		s := newSeqHistory()
		s.add(0, putIn(n, shaA), Output{Ambiguous: true})
		s.add(0, putIn(n, shaB), Output{Ambiguous: true})
		s.add(1, statIn(n), Output{OK: true, FileID: "C"})
		e := expectOf(t, s)[n]
		require.NotNil(t, e.Required)
		assert.Equal(t, File{FileID: "C", SHA: shaA, Alt: [][32]byte{shaB}}, *e.Required)
		assert.Equal(t, [][32]byte{shaA, shaB}, e.Unknown, "one of them is not pinned yet")
		assert.True(t, e.Required.matches(shaB))
		assert.False(t, e.Required.matches(sha256.Sum256([]byte("c"))))

		// Each pin uses one up: a third unexplained file is an error.
		s.add(1, deleteIn(n, "C"), Output{OK: true})
		s.add(1, statIn(n), Output{OK: true, FileID: "D"})
		e = expectOf(t, s)[n]
		assert.Equal(t, "D", e.Required.FileID)
		assert.Empty(t, e.Unknown)
		s.add(1, deleteIn(n, "D"), Output{OK: true})
		s.add(1, statIn(n), Output{OK: true, FileID: "E"})
		_, err := ExpectedState(&s.h)
		assert.Error(t, err)
	})
	t.Run("a reused name: an acknowledged put after an ambiguous one", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaA), Output{Ambiguous: true, FileID: "A"})
		s.add(0, putIn(n, shaB), Output{OK: true, FileID: "B"})
		e := expectOf(t, s)[n]
		require.NotNil(t, e.Required)
		assert.Equal(t, File{FileID: "B", SHA: shaB}, *e.Required)
		assert.Equal(t, []File{{FileID: "A", SHA: shaA}}, e.Maybe)
	})
	t.Run("a stat of an unexplained file is an error", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn(n, shaA), Output{OK: true, FileID: "A"})
		s.add(1, statIn(n), Output{OK: true, FileID: "Z"})
		_, err := ExpectedState(&s.h)
		assert.Error(t, err)
	})
}

func TestExpected_Explain(t *testing.T) {
	sha := shaA
	e := Expected{
		Required: &File{FileID: "A", SHA: shaA},
		Gone:     map[string]bool{"G": true},
	}
	f, err := e.explain("A")
	require.NoError(t, err)
	assert.Equal(t, shaA, f.SHA)
	_, err = e.explain("X")
	assert.Error(t, err, "another file than the required one")
	assert.Error(t, e.explainMissing(), "the required file is missing")

	e = Expected{Maybe: []File{{FileID: "M", SHA: shaB}}, Unknown: [][32]byte{sha}, Gone: map[string]bool{"G": true}}
	f, err = e.explain("M")
	require.NoError(t, err)
	assert.Equal(t, shaB, f.SHA)
	f, err = e.explain("U")
	require.NoError(t, err, "an unknown-id put explains a fresh id")
	assert.Equal(t, shaA, f.SHA)
	_, err = e.explain("G")
	assert.Error(t, err, "a deleted file came back")
	assert.NoError(t, e.explainMissing())

	_, err = Expected{}.explain("Q")
	assert.Error(t, err, "a file nobody put")
}

func statusResp(at int64, statuses map[string]string) *pb_meta.ClusterStatusResponse {
	resp := &pb_meta.ClusterStatusResponse{GeneratedAtUnixMs: at}
	for _, id := range []string{"storage-0", "storage-1", "storage-2"} {
		if st, ok := statuses[id]; ok {
			resp.StorageNodes = append(resp.StorageNodes, &pb_meta.StorageNodeStatus{NodeId: id, Status: st})
		}
	}
	return resp
}

// fullySampled returns a sampler whose samples, every interval from
// begin, cover its whole window and saw no death.
func fullySampled(begin time.Time, window time.Duration) *DeathSampler {
	s := NewDeathSampler(begin, begin, LivenessSampleInterval)
	for at := LivenessSampleInterval; at <= window; at += LivenessSampleInterval {
		s.Sample(begin.Add(at), nil, true)
	}
	s.Finish(begin.Add(window))
	return s
}

func TestCheckNoFalseDeaths(t *testing.T) {
	begin := time.Now()
	log := NewStatusLog(begin)
	log.Observe(statusResp(1, map[string]string{"storage-0": "alive", "storage-1": "alive", "storage-2": "dead"}))
	log.Observe(statusResp(2, map[string]string{"storage-0": "dead", "storage-1": "suspect", "storage-2": "dead"}))
	log.Observe(statusResp(3, map[string]string{"storage-0": "alive", "storage-1": "alive", "storage-2": "alive"}))
	events := log.Events()

	var changed int
	for _, ev := range events {
		if ev.Type == console.EventNodeStatusChanged {
			changed++
		}
	}
	assert.Equal(t, 6, changed, "storage-2 dead in the first poll counts as a change")
	ok, failed := log.Polls()
	assert.Equal(t, 3, ok)
	assert.Zero(t, failed)

	sampled := fullySampled(begin, 10*time.Second)
	err := CheckNoFalseDeaths(context.Background(), log, sampled, map[string]bool{"storage-0": true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "storage-2")
	assert.NotContains(t, err.Error(), "storage-0")
	assert.NoError(t, CheckNoFalseDeaths(context.Background(), log, sampled, map[string]bool{"storage-0": true, "storage-2": true}))
	assert.True(t, strings.Contains(log.String(), "storage-1"), "the log renders the events")
}

// TestCheckNoFalseDeaths_SampledDeath: a death the ClusterStatus polls
// missed (undone before the next poll) is caught by the FSM samples. Dead
// marks from before the judged window (a restarted node replaying its log)
// are not judged.
func TestCheckNoFalseDeaths_SampledDeath(t *testing.T) {
	begin := time.Now()
	log := NewStatusLog(begin)
	log.Observe(statusResp(1, map[string]string{"storage-0": "alive", "storage-1": "alive", "storage-2": "alive"}))

	s := NewDeathSampler(begin, begin, LivenessSampleInterval)
	dead := func(id string, markedAt time.Time) fsm.NodeEntry {
		return fsm.NodeEntry{NodeID: id, Status: fsm.NodeStatusDead, UpdatedAt: markedAt}
	}
	alive := fsm.NodeEntry{NodeID: "storage-0", Status: fsm.NodeStatusAlive, UpdatedAt: begin.Add(time.Second)}
	for at := LivenessSampleInterval; at <= 2*time.Second; at += LivenessSampleInterval {
		nodes := []fsm.NodeEntry{alive, dead("storage-2", begin.Add(-time.Minute))} // replayed, before the window
		if at == time.Second {
			nodes = append(nodes, dead("storage-1", begin.Add(at-10*time.Millisecond)))
		}
		got := s.Sample(begin.Add(at), nodes, true)
		if at == time.Second {
			require.Len(t, got, 1, "the new death is returned once")
			assert.Equal(t, "storage-1", got[0].NodeID)
		} else {
			assert.Empty(t, got)
		}
	}
	// The same dead mark seen again (another FSM, a later sample) is one death.
	assert.Empty(t, s.Sample(begin.Add(2*time.Second), []fsm.NodeEntry{dead("storage-1", begin.Add(time.Second-10*time.Millisecond))}, true))
	s.Finish(begin.Add(2 * time.Second))
	require.Len(t, s.Deaths(), 1)
	assert.Equal(t, time.Second, s.Deaths()[0].At)

	err := CheckNoFalseDeaths(context.Background(), log, s, map[string]bool{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "storage-1")
	assert.NotContains(t, err.Error(), "storage-2", "a dead mark from before the window")
	assert.NoError(t, CheckNoFalseDeaths(context.Background(), log, s, map[string]bool{"storage-1": true}))
}

// TestDeathSampler_Coverage: samples cover the window except where two
// successful ones are more than two intervals apart, and the window's ends
// count too.
func TestDeathSampler_Coverage(t *testing.T) {
	begin := time.Now()
	s := NewDeathSampler(begin, begin, LivenessSampleInterval)
	s.Sample(begin.Add(50*time.Millisecond), nil, true)
	s.Sample(begin.Add(100*time.Millisecond), nil, false)
	s.Sample(begin.Add(150*time.Millisecond), nil, false)
	s.Sample(begin.Add(1050*time.Millisecond), nil, true) // 1 s after the last good one: 900 ms blind
	s.Sample(begin.Add(1100*time.Millisecond), nil, true)
	s.Finish(begin.Add(2 * time.Second)) // 900 ms after the last good one: 800 ms blind

	st := s.Stats()
	assert.Equal(t, 3, st.OK)
	assert.Equal(t, 2, st.Failed)
	assert.Equal(t, 2*time.Second, st.Window)
	assert.Equal(t, 1700*time.Millisecond, st.Blind)
	assert.Equal(t, time.Second, st.LongestGap)
	assert.InDelta(t, 0.15, st.Coverage(), 1e-9)
}

// TestCheckNoFalseDeaths_NeedsObservations: a run whose observers saw
// nothing, or too little of the judged window, cannot pass.
func TestCheckNoFalseDeaths_NeedsObservations(t *testing.T) {
	begin := time.Now()
	polled := NewStatusLog(begin)
	polled.Observe(statusResp(1, map[string]string{"storage-0": "alive"}))

	none := NewDeathSampler(begin, begin, LivenessSampleInterval)
	none.Sample(begin.Add(time.Second), nil, false)
	none.Finish(begin.Add(10 * time.Second))
	err := CheckNoFalseDeaths(context.Background(), polled, none, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no FSM sample succeeded")

	sparse := NewDeathSampler(begin, begin, LivenessSampleInterval)
	sparse.Sample(begin.Add(time.Second), nil, true)
	sparse.Finish(begin.Add(10 * time.Second))
	err = CheckNoFalseDeaths(context.Background(), polled, sparse, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cover")

	unpolled := NewStatusLog(begin)
	unpolled.PollFailed()
	err = CheckNoFalseDeaths(context.Background(), unpolled, fullySampled(begin, 10*time.Second), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no ClusterStatus poll succeeded")

	assert.NoError(t, CheckNoFalseDeaths(context.Background(), polled, fullySampled(begin, 10*time.Second), nil))
}

// TestInvariants_FlippedReplicaRepair checks the Review Focus 4 invariant:
// a flipped replica nobody reads stays corrupt (nothing scrubs), so
// CheckFlipsRepaired fails; once ReadFlippedReplicas has read it, the node
// quarantines and reports it, replication converges and the check passes.
func TestInvariants_FlippedReplicaRepair(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a cluster")
	}
	const seed = 11
	ctx := context.Background()
	c := StartCluster(t, seed)
	iv := NewInvariants(t, c, seed)
	require.NoError(t, waitReady(ctx, iv.admin))

	cl, err := NewSDKClient(ctx, c.NewClient(t), c.MetaAddrs())
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	data := make([]byte, 3*ChunkSize/2)
	for i := range data {
		data[i] = byte(i * 7)
	}
	_, err = cl.Put(ctx, Name(seed, 0, 0), data)
	require.NoError(t, err)

	node := -1
	for i := range NumStorage {
		if ids, err := c.Store(i).List(); err == nil && len(ids) > 0 {
			node = i
			break
		}
	}
	require.GreaterOrEqual(t, node, 0, "no storage node holds a chunk")
	in := NewInjector(c, rand.New(rand.NewPCG(seed, 0x5eed)), t.Logf)
	id, err := in.FlipByte(node)
	require.NoError(t, err)
	flips := []Flip{{Node: node, ChunkID: id}}

	// Nothing reads the replica: it stays corrupt.
	err = iv.CheckFlipsRepaired(ctx, flips, time.Now().Add(3*time.Second))
	require.Error(t, err, "a flipped replica was repaired without being read")
	assert.Contains(t, err.Error(), id)

	live, n, err := iv.ReadFlippedReplicas(ctx, flips)
	require.NoError(t, err)
	assert.Equal(t, 1, live)
	assert.GreaterOrEqual(t, n, ReplicationFactor, "every replica of the chunk is read")
	require.NoError(t, iv.CheckReplication(ctx, time.Now().Add(ConvergeTimeout)))
	require.NoError(t, iv.CheckFlipsRepaired(ctx, flips, time.Now().Add(ConvergeTimeout)))
}

func TestNeedLiveFlip(t *testing.T) {
	assert.True(t, needLiveFlip(Scenarios["flip-byte"], 0), "flip-byte must end with a live flip, even if none was made")
	assert.True(t, needLiveFlip(Scenarios["flip-byte"], 3))
	assert.False(t, needLiveFlip(Scenarios["mixed"], 0), "mixed without a flip")
	assert.True(t, needLiveFlip(Scenarios["mixed"], 1))
	for _, name := range []string{"kill-storage", "isolate-storage", "isolate-leader", "kill-meta", "slow-link"} {
		assert.False(t, needLiveFlip(Scenarios[name], 0), name)
	}
}

func TestPinnedFile(t *testing.T) {
	assert.Equal(t, "chaos-pinned/7", PinnedName(7))
	assert.False(t, strings.HasPrefix(PinnedName(7), Prefix(7)), "the workers' Lists must not see it")
	a := pinnedPayload(7)
	assert.Len(t, a, PinnedChunks*ChunkSize)
	assert.Equal(t, a, pinnedPayload(7), "seeded")
	assert.NotEqual(t, a, pinnedPayload(8))
}

// TestInvariants_QuarantinedButNotRepaired: a replica quarantined on its
// node whose eviction and repair never happened (here quarantined straight
// in the store, so nothing is reported) leaves the flipped node without the
// chunk while FSM chunk health may still count it as serving, so
// CheckReplication can pass, and so would "the flipped node no longer
// holds it". The replica set is not sound, and CheckFlipsRepaired must
// fail (Review Focus 4).
func TestInvariants_QuarantinedButNotRepaired(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a cluster")
	}
	const seed = 12
	ctx := context.Background()
	c := StartCluster(t, seed)
	iv := NewInvariants(t, c, seed)
	require.NoError(t, waitReady(ctx, iv.admin))

	cl, err := NewSDKClient(ctx, c.NewClient(t), c.MetaAddrs())
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	data := make([]byte, ChunkSize/2)
	for i := range data {
		data[i] = byte(i * 11)
	}
	fileID, err := cl.Put(ctx, Name(seed, 0, 0), data)
	require.NoError(t, err)
	recs, err := c.LeaderFSM().GetFileChunks(fileID)
	require.NoError(t, err)
	require.Len(t, recs, 1)
	chunkID := recs[0].ChunkID
	node := -1
	for i := range NumStorage {
		if c.Store(i).Exists(chunkID) {
			node = i
			break
		}
	}
	require.GreaterOrEqual(t, node, 0)
	require.NoError(t, iv.CheckReplication(ctx, time.Now().Add(ConvergeTimeout)))
	flips := []Flip{{Node: node, ChunkID: chunkID}}

	// Quarantined, never reported: no repair. One look, before a repair
	// could run. The node's next heartbeat reports the chunk removed, so
	// the FSM may still list the replica on the node ("does not hold it")
	// or have evicted it already (the chunk is short of RF): either way
	// the set is unsound.
	require.NoError(t, c.Store(node).Quarantine(chunkID))
	err = iv.CheckFlipsRepaired(ctx, flips, time.Now())
	require.Error(t, err, "a quarantined replica that was never re-replicated passed")
	assert.Regexp(t, `does not hold it|serving replicas, want`, err.Error())
}

// TestCheckNonVacuous: a run whose workload got nothing acknowledged, or
// whose every operation was ambiguous, judges nothing and must fail.
func TestCheckNonVacuous(t *testing.T) {
	ok := Result{Ops: 3000, Ambiguous: 30, PutsOK: 150}
	assert.NoError(t, CheckNonVacuous(ok))

	noPuts := ok
	noPuts.PutsOK = 0
	err := CheckNonVacuous(noPuts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "acknowledged Puts")

	allAmbiguous := ok
	allAmbiguous.Ambiguous = allAmbiguous.Ops
	err = CheckNonVacuous(allAmbiguous)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "definite")

	assert.NoError(t, CheckNonVacuous(Result{Ops: MinDefiniteOps, PutsOK: MinPutsOK}), "the floor itself passes")
}

// TestInvariants_DeletesReclaimed: a deleted file's chunks stay deleting
// until every replica's node deleted them and reported it, so
// CheckDeletesReclaimed fails right after the Delete and passes once the
// cluster reclaimed them (Guarantee 7).
func TestInvariants_DeletesReclaimed(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a cluster")
	}
	const seed = 13
	ctx := context.Background()
	c := StartCluster(t, seed)
	iv := NewInvariants(t, c, seed)
	require.NoError(t, waitReady(ctx, iv.admin))
	cl, err := NewSDKClient(ctx, c.NewClient(t), c.MetaAddrs())
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })

	fileID, err := cl.Put(ctx, Name(seed, 0, 0), make([]byte, 3*ChunkSize/2))
	require.NoError(t, err)
	require.NoError(t, iv.CheckDeletesReclaimed(ctx, time.Now()), "nothing deleted yet")
	require.NoError(t, cl.Delete(ctx, fileID))

	err = iv.CheckDeletesReclaimed(ctx, time.Now())
	require.Error(t, err, "chunks no node has deleted yet")
	assert.Contains(t, err.Error(), "deleting")
	require.NoError(t, iv.CheckDeletesReclaimed(ctx, time.Now().Add(ConvergeTimeout)))
}
