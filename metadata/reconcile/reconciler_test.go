package reconcile

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var t0 = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

// fsmProposer applies proposals straight to the FSM, as a leader would.
type fsmProposer struct {
	fsm      *fsm.MetadataFSM
	follower atomic.Bool // set to act as a follower
}

func (p *fsmProposer) IsLeader() bool { return !p.follower.Load() }

func (p *fsmProposer) Propose(cmd fsm.MetadataCommand) error {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	if out := p.fsm.Apply(&raft.Log{Data: raw}); out != nil {
		return out.(error)
	}
	return nil
}

type fakeScheduler struct{ requested []string }

func (s *fakeScheduler) RequestRepair(chunkID string) { s.requested = append(s.requested, chunkID) }

type harness struct {
	t     *testing.T
	fsm   *fsm.MetadataFSM
	prop  *fsmProposer
	sched *fakeScheduler
	rec   *Reconciler
}

// newHarness builds a reconciler with replication factor rf over an FSM
// holding alive nodes a, b, c and d.
func newHarness(t *testing.T, rf int) *harness {
	t.Helper()
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	h := &harness{t: t, fsm: m, prop: &fsmProposer{fsm: m}, sched: &fakeScheduler{}}
	h.rec = NewReconciler(m, h.prop, h.sched, rf)
	for _, id := range []string{"a", "b", "c", "d"} {
		h.apply(fsm.CmdRegisterNode, fsm.CommandRegisterNode{NodeID: id, Address: id + ":4000", CreatedAt: t0})
	}
	return h
}

func (h *harness) apply(typ fsm.MetadataCmdType, payload any) {
	h.t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(h.t, err)
	cmd, err := json.Marshal(fsm.MetadataCommand{Type: typ, Payload: raw})
	require.NoError(h.t, err)
	if out := h.fsm.Apply(&raft.Log{Data: cmd}); out != nil {
		require.NoError(h.t, out.(error))
	}
}

// file creates file fileID with one chunk per chunkID; each chunk is
// committed at committedAt on replicas, or left allocated if there are none.
func (h *harness) file(fileID string, committedAt time.Time, chunkIDs []string, replicas ...string) {
	h.t.Helper()
	h.apply(fsm.CmdCreateFile, fsm.CommandCreateFile{
		FileID: fileID, FileName: fileID, ChunkIDs: chunkIDs,
		FileSize: uint64(len(chunkIDs)), ChunkSize: 1, CreatedAt: t0,
	})
	if len(replicas) == 0 {
		return
	}
	for _, cid := range chunkIDs {
		h.apply(fsm.CmdCommitChunk, fsm.CommandCommitChunk{
			ChunkID: cid, FileID: fileID, NodeIDs: replicas, Checksum: []byte("sum"), Size: 1, CommittedAt: committedAt,
		})
	}
}

func (h *harness) chunk(id string) *fsm.ChunkRecord {
	h.t.Helper()
	ck, err := h.fsm.GetChunk(id)
	require.NoError(h.t, err)
	return ck
}

func (h *harness) evict(chunkID, nodeID string) {
	h.t.Helper()
	h.apply(fsm.CmdEvictChunkFromNode, fsm.CommandEvictChunkFromNode{ChunkID: chunkID, NodeID: nodeID, EvictedAt: t0})
}

// Rules for chunks a node reports holding: one test per row.

func TestHeld_UnknownChunkIsDeleted(t *testing.T) {
	h := newHarness(t, 3)

	assert.Equal(t, []string{"ghost"}, h.rec.ApplyIncremental("a", []string{"ghost"}, nil))
	assert.Empty(t, h.sched.requested)
}

func TestHeld_DeletingChunkIsDeleted(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a")
	h.apply(fsm.CmdDeleteFile, fsm.CommandDeleteFile{FileID: "f1", UpdatedAt: t0})

	// d holds a copy the FSM never listed, a is a listed holder.
	assert.Equal(t, []string{"c1"}, h.rec.ApplyIncremental("d", []string{"c1"}, nil))
	assert.Equal(t, []string{"c1"}, h.rec.ApplyIncremental("a", []string{"c1"}, nil))
	assert.Equal(t, []string{"a"}, h.chunk("c1").Replicas, "deletion is confirmed by the removal report, not here")
}

func TestHeld_CompleteUnlistedUnderReplicatedIsAdopted(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b")

	assert.Empty(t, h.rec.ApplyIncremental("c", []string{"c1"}, nil))
	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas)
}

func TestHeld_CompleteUnlistedAtReplicationFactorIsDeleted(t *testing.T) {
	h := newHarness(t, 2)
	h.file("f1", t0, []string{"c1"}, "a", "b")

	assert.Equal(t, []string{"c1"}, h.rec.ApplyIncremental("c", []string{"c1"}, nil))
	assert.Equal(t, []string{"a", "b"}, h.chunk("c1").Replicas)
}

// drainedCopy leaves c1 of f1 listed on a and d, with draining node c
// holding an unlisted copy: c's copy was evicted once d had it.
func drainedCopy(t *testing.T, rf int) *harness {
	t.Helper()
	h := newHarness(t, rf)
	h.file("f1", t0, []string{"c1"}, "a", "c")
	h.apply(fsm.CmdDeregisterNode, fsm.CommandDeregisterNode{NodeID: "c", UpdatedAt: t0})
	h.apply(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: "c1", NodeID: "d"})
	h.evict("c1", "c")
	return h
}

func TestHeld_CompleteUnlistedSurplusOnDrainingNodeIsDeleted(t *testing.T) {
	h := drainedCopy(t, 2)

	assert.Equal(t, []string{"c1"}, h.rec.ApplyIncremental("c", []string{"c1"}, nil))
	assert.Equal(t, []string{"a", "d"}, h.chunk("c1").Replicas)
}

func TestHeld_CompleteUnlistedUnderReplicatedOnDrainingNodeIsKept(t *testing.T) {
	h := drainedCopy(t, 2)
	h.apply(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "d", UpdatedAt: t0}) // the new copy died

	assert.Empty(t, h.rec.ApplyIncremental("c", []string{"c1"}, nil), "possibly the last good copy")
	assert.Equal(t, []string{"a", "d"}, h.chunk("c1").Replicas, "not listed: the node is leaving")
}

func TestHeld_CompleteUnlistedOnUnrevivedNodeIsKept(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")
	// c died and was evicted; its revival failed, so it still reads dead.
	h.apply(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "c", UpdatedAt: t0})
	h.evict("c1", "c")

	assert.Empty(t, h.rec.ApplyFull("c", []string{"c1"}, t0.Add(time.Hour)))
	assert.Equal(t, []string{"a", "b"}, h.chunk("c1").Replicas)
}

func TestHeld_CompleteUnlistedWithSuspectReplicaIsKept(t *testing.T) {
	h := newHarness(t, 2)
	h.file("f1", t0, []string{"c1"}, "a", "b")
	h.apply(fsm.CmdMarkNodeSuspect, fsm.CommandMarkNodeSuspect{NodeID: "b", UpdatedAt: t0})

	// a and b meet RF, but b may be dying: c's copy is not surplus yet, and
	// the chunk is not under-replicated either.
	assert.Empty(t, h.rec.ApplyIncremental("c", []string{"c1"}, nil))
	assert.Equal(t, []string{"a", "b"}, h.chunk("c1").Replicas)
}

func TestHeld_CompleteListedIsKept(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")

	assert.Empty(t, h.rec.ApplyFull("a", []string{"c1"}, t0.Add(time.Hour)))
	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas)
	assert.Empty(t, h.sched.requested)
}

func TestHeld_AllocatedChunkIsIgnored(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}) // upload in flight

	assert.Empty(t, h.rec.ApplyIncremental("a", []string{"c1"}, nil))
	ck := h.chunk("c1")
	assert.Equal(t, fsm.ChunkStatusAllocated, ck.Status)
	assert.Empty(t, ck.Replicas)
}

func TestHeld_LostChunkOnDeadNodeIsNotRecovered(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a")
	h.apply(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "a", UpdatedAt: t0})
	h.evict("c1", "a")
	h.apply(fsm.CmdMarkChunkLost, fsm.CommandMarkChunkLost{ChunkID: "c1"})

	assert.Empty(t, h.rec.ApplyFull("a", []string{"c1"}, t0.Add(time.Hour)), "kept for after the revival")
	assert.Equal(t, fsm.ChunkStatusLost, h.chunk("c1").Status)
	assert.Empty(t, h.sched.requested)
}

func TestHeld_LostChunkIsRecovered(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a")
	h.evict("c1", "a")
	h.apply(fsm.CmdMarkChunkLost, fsm.CommandMarkChunkLost{ChunkID: "c1"})

	assert.Empty(t, h.rec.ApplyFull("a", []string{"c1"}, t0.Add(time.Hour)))
	ck := h.chunk("c1")
	assert.Equal(t, fsm.ChunkStatusComplete, ck.Status)
	assert.Equal(t, []string{"a"}, ck.Replicas)
	assert.Equal(t, []string{"c1"}, h.sched.requested, "the recovered chunk is re-replicated")
}

// Chunks a node no longer holds.

func TestApplyIncremental_RemovedEvictsAndSchedules(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1", "c2"}, "a", "b", "c")

	assert.Empty(t, h.rec.ApplyIncremental("a", nil, []string{"c1", "ghost"}))
	assert.Equal(t, []string{"b", "c"}, h.chunk("c1").Replicas)
	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c2").Replicas)
	assert.Equal(t, []string{"c1"}, h.sched.requested)
}

func TestApplyIncremental_RemovedDeletingChunkIsPurged(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b")
	h.apply(fsm.CmdDeleteFile, fsm.CommandDeleteFile{FileID: "f1", UpdatedAt: t0})

	h.rec.ApplyIncremental("a", nil, []string{"c1"})
	h.rec.ApplyIncremental("b", nil, []string{"c1"})

	_, err := h.fsm.GetChunk("c1")
	assert.ErrorIs(t, err, fsm.ErrChunkNotFound, "purged once every holder reported it gone")
	_, err = h.fsm.GetFile("f1")
	assert.ErrorIs(t, err, fsm.ErrFileNotFound)
	assert.Empty(t, h.sched.requested, "a deleted chunk is never repaired")
}

func TestApplyIncremental_ChunkInBothListsCountsAsRemoved(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")

	assert.Empty(t, h.rec.ApplyIncremental("a", []string{"c1"}, []string{"c1"}))
	assert.Equal(t, []string{"b", "c"}, h.chunk("c1").Replicas)
}

func TestApplyFull_EvictsMissingCommittedBefore(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1", "c2"}, "a", "b", "c")

	deletes := h.rec.ApplyFull("a", []string{"c2"}, t0.Add(time.Minute))

	assert.Empty(t, deletes)
	assert.Equal(t, []string{"b", "c"}, h.chunk("c1").Replicas)
	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c2").Replicas)
	assert.Equal(t, []string{"c1"}, h.sched.requested)
}

func TestApplyFull_KeepsChunkCommittedAfterReport(t *testing.T) {
	h := newHarness(t, 3)
	reportTime := t0
	h.file("f1", reportTime.Add(time.Second), []string{"c1"}, "a", "b", "c")
	h.file("f2", reportTime, []string{"c2"}, "a", "b", "c") // committed at the report instant

	assert.Empty(t, h.rec.ApplyFull("a", nil, reportTime))
	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas, "committed while the report was in flight")
	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c2").Replicas)
	assert.Empty(t, h.sched.requested)
}

func TestApplyFull_RevivedNodeRestoresReplica(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1", "c2"}, "a", "b", "c")
	// c died: the watcher's repair evicted it everywhere. Then it came back.
	h.apply(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "c", UpdatedAt: t0})
	h.evict("c1", "c")
	h.evict("c2", "c")
	h.apply(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: "c2", NodeID: "d"}) // c2 was repaired meanwhile
	h.apply(fsm.CmdMarkNodeAlive, fsm.CommandMarkNodeAlive{NodeID: "c", UpdatedAt: t0})

	deletes := h.rec.ApplyFull("c", []string{"c1", "c2"}, t0.Add(time.Hour))

	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas, "the revived copy is listed again")
	assert.Equal(t, []string{"c2"}, deletes, "c2 is back at RF without c")
	assert.Equal(t, []string{"a", "b", "d"}, h.chunk("c2").Replicas)
}

// Review Focus #4: a file deleted while a holder was dead.
func TestApplyFull_ReturningNodeDeletesChunksOfDeletedFile(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b")
	h.file("f2", t0, []string{"c2"}, "a", "c")
	h.apply(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: "a", UpdatedAt: t0})
	h.evict("c1", "a")
	h.evict("c2", "a")
	h.apply(fsm.CmdDeleteFile, fsm.CommandDeleteFile{FileID: "f1", UpdatedAt: t0})
	h.apply(fsm.CmdDeleteFile, fsm.CommandDeleteFile{FileID: "f2", UpdatedAt: t0})
	h.rec.ApplyIncremental("c", nil, []string{"c2"}) // c2 fully purged, c1 still deleting on b
	h.apply(fsm.CmdMarkNodeAlive, fsm.CommandMarkNodeAlive{NodeID: "a", UpdatedAt: t0})

	assert.Equal(t, []string{"c1", "c2"}, h.rec.ApplyFull("a", []string{"c2", "c1", "c1"}, t0.Add(time.Hour)))
}

func TestUnwanted_RejudgesAgainstCurrentState(t *testing.T) {
	h := newHarness(t, 2)
	h.file("surplus", t0, []string{"s"}, "a", "b")
	h.file("listed", t0, []string{"l"}, "a", "b", "c")
	h.file("needed", t0, []string{"n"}, "a")
	h.file("lost", t0, []string{"x"}, "a")
	h.evict("x", "a")
	h.apply(fsm.CmdMarkChunkLost, fsm.CommandMarkChunkLost{ChunkID: "x"})
	h.file("uploading", t0, []string{"u"})
	h.file("gone", t0, []string{"g"}, "a")
	h.apply(fsm.CmdDeleteFile, fsm.CommandDeleteFile{FileID: "gone", UpdatedAt: t0})

	got := h.rec.Unwanted("c", []string{"g", "l", "n", "orphan", "s", "u", "x"})

	assert.Equal(t, []string{"g", "orphan", "s"}, got, "only deleting, unknown and surplus copies")
	assert.Equal(t, fsm.ChunkStatusLost, h.chunk("x").Status, "judging changes nothing")
	assert.Equal(t, []string{"a"}, h.chunk("n").Replicas)
	assert.Empty(t, h.rec.Unwanted("ghost-node", []string{"orphan"}))
}
