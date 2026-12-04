//go:build chaos || integration

package chaos

import (
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seqHistory records ops back to back, each in its own time slot, so
// every op strictly follows the one before it.
type seqHistory struct {
	h   History
	now time.Time
}

func newSeqHistory() *seqHistory {
	return &seqHistory{now: time.Unix(1_000, 0)}
}

// add records op (in, out) for client in the next time slot.
func (s *seqHistory) add(client int, in Input, out Output) {
	call := s.now
	s.now = s.now.Add(time.Second)
	s.h.Record(client, in, call, s.now, out)
	s.now = s.now.Add(time.Second)
}

func (s *seqHistory) linearizable() bool {
	return porcupine.CheckOperations(Model(), s.h.Operations())
}

var (
	shaA = sha256.Sum256([]byte("a"))
	shaB = sha256.Sum256([]byte("b"))
)

func putIn(name string, sha [32]byte) Input { return Input{Kind: OpPut, Name: name, SHA: sha} }
func statIn(name string) Input              { return Input{Kind: OpStat, Name: name} }
func deleteIn(name, id string) Input        { return Input{Kind: OpDelete, Name: name, FileID: id} }
func listIn(prefix string) Input            { return Input{Kind: OpList, Prefix: prefix} }

func TestModel_SequentialPutStatDelete(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
	s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})
	s.add(1, deleteIn("p/a", "A"), Output{OK: true})
	s.add(2, statIn("p/a"), Output{NotFound: true})
	// The name is free again.
	s.add(0, putIn("p/a", shaB), Output{OK: true, FileID: "B"})
	s.add(2, statIn("p/a"), Output{OK: true, FileID: "B"})
	assert.True(t, s.linearizable())

	// A Stat answering a deleted file after its Delete returned is stale.
	s.add(1, deleteIn("p/a", "B"), Output{OK: true})
	s.add(2, statIn("p/a"), Output{OK: true, FileID: "B"})
	assert.False(t, s.linearizable())
}

func TestModel_StatWrongFileIDIsViolation(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
	s.add(1, statIn("p/a"), Output{OK: true, FileID: "X"})
	assert.False(t, s.linearizable())
}

func TestModel_PutNameTakenRequiresPresence(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{NameTaken: true})
	assert.False(t, s.linearizable(), "NameTaken on a free name")

	s = newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
	s.add(0, putIn("p/a", shaB), Output{NameTaken: true})
	assert.True(t, s.linearizable())

	// And a Put that succeeds on a taken name is a violation.
	s.add(0, putIn("p/a", shaB), Output{OK: true, FileID: "B"})
	assert.False(t, s.linearizable(), "Put OK on a taken name")
}

func TestModel_DefiniteFailedPutHasNoEffect(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{})
	s.add(1, statIn("p/a"), Output{NotFound: true})
	assert.True(t, s.linearizable())

	s = newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{FileID: "A"})
	s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})
	assert.False(t, s.linearizable(), "a definitely failed Put took effect")
}

func TestModel_AmbiguousPutEitherWay(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fileID string // what the ambiguous Put learned, if anything
		stat   Output
	}{
		{"took effect, id known", "A", Output{OK: true, FileID: "A"}},
		{"took effect, id unknown", "", Output{OK: true, FileID: "A"}},
		{"never took effect", "A", Output{NotFound: true}},
		{"never took effect, id unknown", "", Output{NotFound: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSeqHistory()
			s.add(0, putIn("p/a", shaA), Output{Ambiguous: true, FileID: tc.fileID})
			s.add(1, statIn("p/a"), tc.stat)
			s.add(2, listIn("p/"), Output{OK: true, Names: namesIf(tc.stat.OK, "p/a")})
			assert.True(t, s.linearizable())
		})
	}

	t.Run("a later Stat pins the unknown id", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn("p/a", shaA), Output{Ambiguous: true})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "X"})
		assert.False(t, s.linearizable())
	})

	t.Run("an unknown id cannot pin to a deleted file", func(t *testing.T) {
		// The resurrected file A is not the ambiguous Put's new file.
		s := newSeqHistory()
		s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
		s.add(1, deleteIn("p/a", "A"), Output{OK: true})
		s.add(0, putIn("p/a", shaB), Output{Ambiguous: true})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})
		assert.False(t, s.linearizable())
	})

	t.Run("an unknown id cannot pin to another name's file", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn("p/b", shaA), Output{OK: true, FileID: "B"})
		s.add(0, putIn("p/a", shaB), Output{Ambiguous: true})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "B"})
		assert.False(t, s.linearizable())
	})

	t.Run("an unknown id pins to a fresh file after a delete", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
		s.add(1, deleteIn("p/a", "A"), Output{OK: true})
		s.add(0, putIn("p/a", shaB), Output{Ambiguous: true})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "C"})
		s.add(2, statIn("p/a"), Output{OK: true, FileID: "C"})
		assert.True(t, s.linearizable())
	})

	t.Run("a known id must match", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn("p/a", shaA), Output{Ambiguous: true, FileID: "A"})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "X"})
		assert.False(t, s.linearizable())
	})

	t.Run("recording it as failed would be a false violation", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn("p/a", shaA), Output{FileID: "A"})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})
		assert.False(t, s.linearizable())
	})

	t.Run("it may appear only after later ops", func(t *testing.T) {
		// The ambiguous Put stays open: a Stat right after it misses the
		// file, one later finds it.
		s := newSeqHistory()
		s.add(0, putIn("p/a", shaA), Output{Ambiguous: true, FileID: "A"})
		s.add(1, statIn("p/a"), Output{NotFound: true})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})
		assert.True(t, s.linearizable())
	})

	t.Run("on a taken name it changes nothing", func(t *testing.T) {
		s := newSeqHistory()
		s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
		s.add(0, putIn("p/a", shaB), Output{Ambiguous: true, FileID: "B"})
		s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})
		assert.True(t, s.linearizable())
	})
}

func namesIf(ok bool, names ...string) []string {
	if ok {
		return names
	}
	return []string{}
}

func TestModel_StaleStatIsViolation(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
	s.add(1, statIn("p/a"), Output{NotFound: true})
	assert.False(t, s.linearizable())
}

func TestModel_ConcurrentStatMayMissPut(t *testing.T) {
	var h History
	t0 := time.Unix(1_000, 0)
	h.Record(0, putIn("p/a", shaA), t0, t0.Add(3*time.Second), Output{OK: true, FileID: "A"})
	h.Record(1, statIn("p/a"), t0.Add(time.Second), t0.Add(2*time.Second), Output{NotFound: true})
	assert.True(t, porcupine.CheckOperations(Model(), h.Operations()))
}

func TestModel_AmbiguousDeleteMayLandLate(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
	s.add(1, deleteIn("p/a", "A"), Output{Ambiguous: true})
	s.add(2, statIn("p/a"), Output{OK: true, FileID: "A"})
	s.add(2, statIn("p/a"), Output{NotFound: true})
	assert.True(t, s.linearizable())
}

func TestModel_ListMatches(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/b", shaB), Output{OK: true, FileID: "B"})
	s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
	s.add(1, putIn("q/c", shaA), Output{OK: true, FileID: "C"})
	s.add(2, listIn("p/"), Output{OK: true, Names: []string{"p/b", "p/a"}})
	s.add(2, listIn(""), Output{OK: true, Names: []string{"p/a", "p/b", "q/c"}})
	s.add(2, listIn("q/"), Output{OK: true, Names: []string{"q/c"}})
	s.add(2, listIn("r/"), Output{OK: true})
	assert.True(t, s.linearizable())

	for _, names := range [][]string{{"p/a"}, {"p/a", "p/b", "q/c"}, {"p/a", "p/b", "p/x"}, nil} {
		bad := newSeqHistory()
		bad.add(0, putIn("p/b", shaB), Output{OK: true, FileID: "B"})
		bad.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
		bad.add(1, putIn("q/c", shaA), Output{OK: true, FileID: "C"})
		bad.add(2, listIn("p/"), Output{OK: true, Names: names})
		assert.False(t, bad.linearizable(), "List(p/) = %v", names)
	}
}

func TestModel_EqualAndDescribe(t *testing.T) {
	m := Model()
	empty := newModelState()
	a := empty.with("p/a", entry{FileID: "A", SHA: shaA})
	assert.True(t, m.Equal(a, newModelState().with("p/a", entry{FileID: "A", SHA: shaA})))
	assert.False(t, m.Equal(a, empty.with("p/a", entry{FileID: "A", SHA: shaB})))
	assert.False(t, m.Equal(a, empty))
	assert.Equal(t, map[string]bool{}, empty.seen, "with copies seen, never mutates it")

	// Same files, different seen FileIDs: different states, same hash.
	_, gone := step(a, deleteIn("p/a", "A"), Output{OK: true})
	assert.False(t, m.Equal(gone, empty))
	assert.Equal(t, m.Hash(gone), m.Hash(empty))
	assert.Equal(t, "{}", m.DescribeState(gone))
	assert.Equal(t, "{p/a=A}", m.DescribeState(a))

	assert.Equal(t, "put(p/a) -> ok A", m.DescribeOperation(putIn("p/a", shaA), Output{OK: true, FileID: "A"}))
	assert.Equal(t, "put(p/a) -> ambiguous", m.DescribeOperation(putIn("p/a", shaA), Output{Ambiguous: true}))
	assert.Equal(t, "put(p/a) -> name taken", m.DescribeOperation(putIn("p/a", shaA), Output{NameTaken: true}))
	assert.Equal(t, "stat(p/a) -> not found", m.DescribeOperation(statIn("p/a"), Output{NotFound: true}))
	assert.Equal(t, "delete(p/a, A) -> ok", m.DescribeOperation(deleteIn("p/a", "A"), Output{OK: true}))
	assert.Equal(t, "list(p/) -> [p/a p/b]", m.DescribeOperation(listIn("p/"), Output{OK: true, Names: []string{"p/a", "p/b"}}))
}

func TestHistory_AmbiguousReturnsAfterEverything(t *testing.T) {
	var h History
	t0 := time.Unix(1_000, 0)
	h.Record(0, putIn("p/a", shaA), t0, t0.Add(time.Second), Output{Ambiguous: true})
	h.Record(1, statIn("p/a"), t0.Add(2*time.Second), t0.Add(5*time.Second), Output{NotFound: true})

	ops := h.Operations()
	require.Len(t, ops, 2)
	assert.Equal(t, int64(0), ops[0].Call)
	assert.Equal(t, int64(5*time.Second+time.Hour), ops[0].Return, "ambiguous: history end + 1h")
	assert.Equal(t, int64(2*time.Second), ops[1].Call)
	assert.Equal(t, int64(5*time.Second), ops[1].Return)
	assert.Equal(t, 1, ops[1].ClientId)
}

func TestHistory_Save(t *testing.T) {
	s := newSeqHistory()
	s.add(0, putIn("p/a", shaA), Output{OK: true, FileID: "A"})
	s.add(1, statIn("p/a"), Output{OK: true, FileID: "A"})

	path := filepath.Join(t.TempDir(), "history.json")
	require.NoError(t, s.h.Save(path))

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var saved []map[string]any
	require.NoError(t, json.Unmarshal(raw, &saved))
	require.Len(t, saved, 2)

	html, err := os.ReadFile(filepath.Join(filepath.Dir(path), "history.html"))
	require.NoError(t, err)
	assert.Contains(t, string(html), "put(p/a)")
}
