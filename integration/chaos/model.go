//go:build chaos || integration

package chaos

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// OpKind is the kind of a workload operation.
type OpKind int

// Workload operations.
const (
	OpPut OpKind = iota
	OpStat
	OpDelete
	OpList
)

func (k OpKind) String() string {
	switch k {
	case OpPut:
		return "put"
	case OpStat:
		return "stat"
	case OpDelete:
		return "delete"
	case OpList:
		return "list"
	}
	return fmt.Sprintf("op(%d)", int(k))
}

// Input is what an operation asked: Put(Name, SHA), Stat(Name),
// Delete(FileID) of the file Stat found under Name, or List(Prefix).
//
// Partition sets the rest: on a List's projection into the partition of
// one name, Name is that name; on a Stat, ForeignID reports that the
// FileID it found belongs to another name.
type Input struct {
	Kind      OpKind
	Name      string
	FileID    string
	SHA       [32]byte
	Prefix    string
	ForeignID bool `json:",omitempty"`
}

// Output is what an operation answered.
//
//   - Ambiguous: the outcome is unknown (see Classify); no other field but
//     FileID, for a Put that learned it, means anything.
//   - OK: it succeeded; FileID is the Put's or the Stat's file, Names the
//     List's names.
//   - NameTaken: a Put found the name taken.
//   - NotFound: a Stat found no complete file under the name.
//   - none of them: it failed definitely, without effect.
//
// SHA is not set: the metadata service does not store a whole-file
// checksum for uploads (see Client.Stat), so Stat checks FileID only.
type Output struct {
	Ambiguous bool
	OK        bool
	NameTaken bool
	NotFound  bool
	FileID    string
	SHA       [32]byte
	Names     []string
	// Err is the error of a failed or ambiguous op, for the saved
	// history; the model ignores it.
	Err string
}

// entry is a complete file in the model. FileID is empty when the file
// came from an ambiguous Put that never learned its ID; the first Stat
// that finds it fills it in.
type entry struct {
	FileID string
	SHA    [32]byte
}

// modelState is the namespace: files maps names to complete files, and
// seen holds every FileID ever bound to a name (deleted ones included),
// so an entry of unknown FileID cannot be pinned to an old file. Steps
// never mutate a state: they return a changed copy.
type modelState struct {
	files map[string]entry
	seen  map[string]bool
}

func newModelState() modelState {
	return modelState{files: map[string]entry{}, seen: map[string]bool{}}
}

// with returns s with name bound to e.
func (s modelState) with(name string, e entry) modelState {
	next := modelState{files: maps.Clone(s.files), seen: s.seen}
	next.files[name] = e
	if e.FileID != "" && !s.seen[e.FileID] {
		next.seen = maps.Clone(s.seen)
		next.seen[e.FileID] = true
	}
	return next
}

func (s modelState) equal(o modelState) bool {
	return maps.Equal(s.files, o.files) && maps.Equal(s.seen, o.seen)
}

// Model is the linearizability model of the namespace: a map from names to
// complete files.
//
// An ambiguous op is recorded as open until after the history ends (see
// History.Operations), so the checker may linearize it at any point after
// its call, the end included. That is how "it took effect, or it did not"
// is modelled without a nondeterministic step: an ambiguous Put adds the
// file when the name is free and changes nothing when it is taken (where
// it could not have taken effect), and one that never took effect is
// linearized last, where nothing observes it. The same goes for an
// ambiguous Delete, which steps like a successful one. Hence a model state
// replayed from a linearization may hold files of ambiguous Puts that
// never took effect, and lack files an ambiguous Delete never removed.
//
// The history is checked per name (see partition), so a state holds one
// name at most.
func Model() porcupine.Model {
	return porcupine.Model{
		Partition: partition,
		Init:      func() any { return newModelState() },
		Step: func(state, input, output any) (bool, any) {
			return step(state.(modelState), input.(Input), output.(Output))
		},
		Equal: func(a, b any) bool {
			return a.(modelState).equal(b.(modelState))
		},
		Hash:              hashState,
		DescribeOperation: describeOperation,
		DescribeState:     describeState,
	}
}

// step applies one operation to s, reporting whether s could have
// answered out.
//
// A Stat that finds an entry of unknown FileID pins it to the FileID it
// saw, unless that FileID was already seen: a file once bound to a name
// (and maybe deleted since) cannot be the ambiguous Put's new file.
//
// Delete never removes an entry of unknown FileID. That relies on the
// Worker's Stat-before-Delete: the Delete's FileID comes from a Stat that
// found the name, which pinned any unknown FileID first; an entry still
// unknown at the Delete was added after that file was removed, so it is a
// different file.
func step(s modelState, in Input, out Output) (bool, modelState) {
	switch in.Kind {
	case OpPut:
		_, taken := s.files[in.Name]
		switch {
		case out.OK:
			if taken {
				return false, s
			}
			return true, s.with(in.Name, entry{FileID: out.FileID, SHA: in.SHA})
		case out.Ambiguous:
			if taken {
				return true, s
			}
			return true, s.with(in.Name, entry{FileID: out.FileID, SHA: in.SHA})
		case out.NameTaken:
			return taken, s
		default: // definite failure
			return true, s
		}

	case OpStat:
		e, found := s.files[in.Name]
		switch {
		case out.OK:
			if !found || in.ForeignID {
				return false, s
			}
			if e.FileID == "" {
				if s.seen[out.FileID] {
					return false, s
				}
				e.FileID = out.FileID
				return true, s.with(in.Name, e)
			}
			return e.FileID == out.FileID, s
		case out.NotFound:
			return !found, s
		default: // ambiguous or failed: no information
			return true, s
		}

	case OpDelete:
		if !out.OK && !out.Ambiguous {
			return true, s
		}
		next := modelState{files: maps.Clone(s.files), seen: s.seen}
		maps.DeleteFunc(next.files, func(_ string, e entry) bool {
			return e.FileID != "" && e.FileID == in.FileID
		})
		return true, next

	case OpList:
		if !out.OK {
			return true, s
		}
		var want []string
		for name := range s.files {
			if strings.HasPrefix(name, in.Prefix) {
				want = append(want, name)
			}
		}
		slices.Sort(want)
		got := slices.Sorted(slices.Values(out.Names))
		return slices.Equal(want, got), s
	}
	return false, s
}

// partition splits a history into one partition per name, which Porcupine
// checks on its own: a history is linearizable if every partition is.
//
//   - A Put, Stat or Delete goes to the partition of its Name (a Delete's
//     Name is that of the Stat that found its file).
//   - A List is projected into the partition of every name under its
//     prefix, and of every name it returned: the projection's Names hold
//     that name if the List returned it, nothing otherwise. Each
//     projection is a membership observation of one name.
//   - A Stat that found a FileID claimed by another name gets ForeignID,
//     which fails it: FileIDs are unique, and a file never changes names.
//     A FileID belongs to the name whose Put returned it, else to the
//     names whose Stats found it. (Unpartitioned, the seen-FileID guard
//     caught this whenever the other name's op linearized first.)
//
// Linearizability is compositional, so for Put, Stat and Delete, each on
// one name, this is exact. It drops one constraint: that the per-name
// observations of a single List come from one snapshot of the namespace.
// A List that mixes two moments, each name right at some point of the
// List's interval, passes.
func partition(history []porcupine.Operation) [][]porcupine.Operation {
	names := map[string]bool{}
	putOwner := map[string]string{}            // FileID -> name of the Put that returned it
	statOwners := map[string]map[string]bool{} // FileID -> names whose Stats found it
	for _, op := range history {
		in, out := op.Input.(Input), op.Output.(Output)
		switch in.Kind {
		case OpPut:
			names[in.Name] = true
			if out.FileID != "" {
				putOwner[out.FileID] = in.Name
			}
		case OpStat:
			names[in.Name] = true
			if out.OK {
				if statOwners[out.FileID] == nil {
					statOwners[out.FileID] = map[string]bool{}
				}
				statOwners[out.FileID][in.Name] = true
			}
		case OpDelete:
			names[in.Name] = true
		case OpList:
			for _, n := range out.Names {
				names[n] = true
			}
		}
	}
	foreign := func(name, fileID string) bool {
		if owner, ok := putOwner[fileID]; ok {
			return owner != name
		}
		for n := range statOwners[fileID] {
			if n != name {
				return true
			}
		}
		return false
	}

	sorted := slices.Sorted(maps.Keys(names))
	parts := map[string][]porcupine.Operation{}
	for _, op := range history {
		in, out := op.Input.(Input), op.Output.(Output)
		if in.Kind != OpList {
			if in.Kind == OpStat && out.OK && foreign(in.Name, out.FileID) {
				in.ForeignID = true
				op.Input = in
			}
			parts[in.Name] = append(parts[in.Name], op)
			continue
		}
		returned := map[string]bool{}
		for _, n := range out.Names {
			returned[n] = true
		}
		for _, n := range sorted {
			if !strings.HasPrefix(n, in.Prefix) && !returned[n] {
				continue
			}
			pin, pout := in, out
			pin.Name = n
			pout.Names = []string{}
			if returned[n] {
				pout.Names = []string{n}
			}
			proj := op
			proj.Input, proj.Output = pin, pout
			parts[n] = append(parts[n], proj)
		}
	}
	out := make([][]porcupine.Operation, 0, len(parts))
	for _, n := range slices.Sorted(maps.Keys(parts)) {
		out = append(out, parts[n])
	}
	return out
}

// hashState hashes the files only; equal states have equal files, so
// equal hashes.
func hashState(state any) uint64 {
	s := state.(modelState)
	h := fnv.New64a()
	for _, name := range slices.Sorted(maps.Keys(s.files)) {
		_, _ = h.Write([]byte(name))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(s.files[name].FileID))
		_, _ = h.Write([]byte{0})
	}
	return h.Sum64()
}

func describeOperation(input, output any) string {
	in, out := input.(Input), output.(Output)
	var call string
	switch in.Kind {
	case OpDelete:
		call = fmt.Sprintf("delete(%s, %s)", in.Name, in.FileID)
	case OpList:
		call = fmt.Sprintf("list(%s)", in.Prefix)
		if in.Name != "" {
			call = fmt.Sprintf("list(%s)[%s]", in.Prefix, in.Name)
		}
	default:
		call = fmt.Sprintf("%s(%s)", in.Kind, in.Name)
	}

	var res string
	switch {
	case out.Ambiguous:
		res = "ambiguous"
		if out.Err != "" {
			res += " (" + out.Err + ")"
		}
	case out.NameTaken:
		res = "name taken"
	case out.NotFound:
		res = "not found"
	case !out.OK:
		res = "failed"
		if out.Err != "" {
			res += " (" + out.Err + ")"
		}
	case in.Kind == OpList:
		res = fmt.Sprint(slices.Sorted(slices.Values(out.Names)))
	case out.FileID != "":
		res = "ok " + out.FileID
		if in.ForeignID {
			res += " (another name's file)"
		}
	default:
		res = "ok"
	}
	return call + " -> " + res
}

func describeState(state any) string {
	s := state.(modelState)
	parts := make([]string, 0, len(s.files))
	for _, name := range slices.Sorted(maps.Keys(s.files)) {
		id := s.files[name].FileID
		if id == "" {
			id = "?"
		}
		parts = append(parts, name+"="+id)
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// History is a concurrent record of workload operations.
type History struct {
	mu  sync.Mutex
	ops []record
}

type record struct {
	client    int
	in        Input
	call, ret time.Time
	out       Output
}

// Record adds an operation by clientID that was called at call and
// returned at ret.
func (h *History) Record(clientID int, in Input, call, ret time.Time, out Output) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, record{client: clientID, in: in, call: call, ret: ret, out: out})
}

// ambiguousGrace is how long after the history's end an ambiguous op is
// taken to return: it may have taken effect at any time after its call.
const ambiguousGrace = time.Hour

// Operations returns the history for Porcupine, timestamps in nanoseconds
// since the first call. An ambiguous op returns ambiguousGrace after the
// last return of any op, so it is concurrent with everything after its
// call.
func (h *History) Operations() []porcupine.Operation {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.ops) == 0 {
		return nil
	}
	start, end := h.ops[0].call, h.ops[0].ret
	for _, r := range h.ops {
		if r.call.Before(start) {
			start = r.call
		}
		if r.ret.After(end) {
			end = r.ret
		}
	}
	ops := make([]porcupine.Operation, 0, len(h.ops))
	for _, r := range h.ops {
		ret := r.ret
		if r.out.Ambiguous {
			ret = end.Add(ambiguousGrace)
		}
		ops = append(ops, porcupine.Operation{
			ClientId: r.client,
			Input:    r.in,
			Call:     int64(r.call.Sub(start)),
			Output:   r.out,
			Return:   int64(ret.Sub(start)),
		})
	}
	return ops
}

// savedOp is an operation as Save writes it.
type savedOp struct {
	ClientID int    `json:"client_id"`
	Call     int64  `json:"call_ns"`
	Return   int64  `json:"return_ns"`
	Input    Input  `json:"input"`
	Output   Output `json:"output"`
	Describe string `json:"describe"`
}

// Save writes the history as JSON to path and Porcupine's visualization
// of it next to it, at path with its extension replaced by .html. info is
// what the linearizability check of h.Operations() returned.
func (h *History) Save(path string, info porcupine.LinearizationInfo) error {
	ops := h.Operations()
	saved := make([]savedOp, 0, len(ops))
	for _, op := range ops {
		saved = append(saved, savedOp{
			ClientID: op.ClientId,
			Call:     op.Call,
			Return:   op.Return,
			Input:    op.Input.(Input),
			Output:   op.Output.(Output),
			Describe: describeOperation(op.Input, op.Output),
		})
	}
	raw, err := json.MarshalIndent(saved, "", "  ")
	if err != nil {
		return fmt.Errorf("chaos: encode history: %w", err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return fmt.Errorf("chaos: save history: %w", err)
	}

	model := Model()
	htmlPath := strings.TrimSuffix(path, filepath.Ext(path)) + ".html"
	if err := porcupine.VisualizePath(model, info, htmlPath); err != nil {
		return fmt.Errorf("chaos: visualize history: %w", err)
	}
	return nil
}
