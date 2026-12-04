//go:build chaos || integration

package chaos

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/console"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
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

func TestCheckNoFalseDeaths(t *testing.T) {
	log := NewStatusLog(time.Now())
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

	err := CheckNoFalseDeaths(context.Background(), events, map[string]bool{"storage-0": true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "storage-2")
	assert.NotContains(t, err.Error(), "storage-0")
	assert.NoError(t, CheckNoFalseDeaths(context.Background(), events, map[string]bool{"storage-0": true, "storage-2": true}))
	assert.True(t, strings.Contains(log.String(), "storage-1"), "the log renders the events")
}
