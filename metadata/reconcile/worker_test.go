package reconcile

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWorker_SubmitDoesNotApply(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")
	w := NewWorker(h.rec)

	w.SubmitIncremental("a", nil, []string{"c1"})
	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas, "nothing is proposed on submit")

	w.Drain()
	assert.Equal(t, []string{"b", "c"}, h.chunk("c1").Replicas)
}

func TestWorker_AppliesQueuedReportsInOrder(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1", "c2"}, "a", "b", "c")
	w := NewWorker(h.rec)

	// c1 was removed then stored again: listed at the end. c2 was stored
	// (already listed) then removed: evicted at the end.
	w.SubmitIncremental("a", nil, []string{"c1"})
	w.SubmitIncremental("a", []string{"c1", "c2"}, nil)
	w.SubmitIncremental("a", nil, []string{"c2"})
	w.Drain()

	assert.Contains(t, h.chunk("c1").Replicas, "a")
	assert.NotContains(t, h.chunk("c2").Replicas, "a")
}

func TestWorker_FullReportSupersedesQueuedReports(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")
	w := NewWorker(h.rec)

	w.SubmitFull("a", nil, t0.Add(time.Minute))            // older: c1 missing
	w.SubmitIncremental("a", nil, []string{"c1"})          // older: c1 removed
	w.SubmitFull("a", []string{"c1"}, t0.Add(time.Minute)) // newest: c1 held
	w.Drain()

	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas)
}

func TestWorker_DeletesWaitForTheNodesHeartbeat(t *testing.T) {
	h := newHarness(t, 3)
	w := NewWorker(h.rec)

	w.SubmitFull("a", []string{"o3", "o1"}, t0)
	w.SubmitIncremental("b", []string{"o9"}, nil)
	w.Drain()
	w.SubmitIncremental("a", []string{"o2", "o1"}, nil)
	w.Drain()

	assert.Equal(t, []string{"o1", "o2"}, w.TakeDeletes("a", 2), "sorted, deduplicated, capped")
	assert.Equal(t, []string{"o3"}, w.TakeDeletes("a", 2), "the rest waits for the next call")
	assert.Empty(t, w.TakeDeletes("a", 2))
	assert.Equal(t, []string{"o9"}, w.TakeDeletes("b", 10))
}

func TestWorker_OverflowAsksForFullReport(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")
	w := NewWorker(h.rec)
	w.SubmitFull("a", []string{"c1"}, t0)
	w.Drain()
	require.False(t, w.NeedsFullReport("a"))

	for i := 0; i <= maxQueuedReports; i++ {
		w.SubmitIncremental("a", []string{fmt.Sprintf("o%d", i)}, []string{"c1"})
	}
	w.Drain()

	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas, "the overflowing queue was dropped")
	assert.Empty(t, w.TakeDeletes("a", 1000))
	assert.True(t, w.NeedsFullReport("a"))
	assert.True(t, w.NeedsFullReport("a"), "asked until one arrives")

	w.SubmitFull("a", []string{"c1"}, t0)
	assert.False(t, w.NeedsFullReport("a"), "a full report answers the request")
}

func TestWorker_FullReportNeededOncePerTerm(t *testing.T) {
	h := newHarness(t, 3)
	w := NewWorker(h.rec)

	assert.True(t, w.NeedsFullReport("a"), "none received yet")
	assert.True(t, w.NeedsFullReport("a"), "asking does not answer")
	w.SubmitFull("a", nil, t0)
	assert.False(t, w.NeedsFullReport("a"))

	w.RequestFullReport("a") // e.g. revived from dead
	assert.True(t, w.NeedsFullReport("a"))
	w.SubmitFull("a", nil, t0)
	assert.False(t, w.NeedsFullReport("a"))

	w.Reset() // a new term
	assert.True(t, w.NeedsFullReport("a"), "reports of the old term do not count")
}

func TestWorker_DropsEverythingWhenNotLeader(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")
	w := NewWorker(h.rec)
	w.SubmitIncremental("a", []string{"orphan"}, nil)
	w.Drain()

	w.SubmitIncremental("a", nil, []string{"c1"})
	h.prop.follower.Store(true)
	w.Drain()
	h.prop.follower.Store(false)
	w.Drain()

	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas)
	assert.Empty(t, w.TakeDeletes("a", 10))
}

func TestWorker_ResetDropsEverything(t *testing.T) {
	h := newHarness(t, 3)
	w := NewWorker(h.rec)
	w.SubmitIncremental("a", []string{"o1"}, nil)
	w.Drain()
	w.SubmitIncremental("a", []string{"o2"}, nil)

	w.Reset()
	w.Drain()

	assert.Empty(t, w.TakeDeletes("a", 10))
}

func TestWorker_StartAppliesSubmittedReports(t *testing.T) {
	h := newHarness(t, 3)
	h.file("f1", t0, []string{"c1"}, "a", "b", "c")
	w := NewWorker(h.rec)
	w.Start(context.Background())
	t.Cleanup(w.Stop)

	w.SubmitIncremental("a", nil, []string{"c1"})

	require.Eventually(t, func() bool {
		ck, err := h.fsm.GetChunk("c1")
		return err == nil && len(ck.Replicas) == 2
	}, 2*time.Second, 5*time.Millisecond)
	w.Stop()
	w.Stop() // idempotent
}

// surplusDelete leaves c with a pending delete of its surplus copy of c1
// (RF 2, c1 on a and b).
func surplusDelete(t *testing.T) (*harness, *Worker) {
	t.Helper()
	h := newHarness(t, 2)
	h.file("f1", t0, []string{"c1"}, "a", "b")
	w := NewWorker(h.rec)
	w.SubmitIncremental("c", []string{"c1"}, nil)
	w.Drain()
	return h, w
}

func TestWorker_TakeDeletesKeepsCopyNeededSinceApply(t *testing.T) {
	h, w := surplusDelete(t)
	// Before c's next heartbeat, a and b both lose their copies.
	w.SubmitIncremental("a", nil, []string{"c1"})
	w.SubmitIncremental("b", nil, []string{"c1"})
	w.Drain()
	require.Empty(t, h.chunk("c1").Replicas)

	assert.Empty(t, w.TakeDeletes("c", 10), "c holds the only copy")
}

func TestWorker_TakeDeletesKeepsCopyOfLostChunk(t *testing.T) {
	// c's surplus copy of c1 is queued for deletion, then a and b die and
	// c1 is lost. Each case changes the state once more and only then lets
	// the delete be taken.
	for name, recoverOn := range map[string]string{
		"still lost":     "",
		"recovered on c": "c", // the FSM now lists c's copy
		"recovered on d": "d", // one alive copy elsewhere: c's is still needed (RF 2)
	} {
		t.Run(name, func(t *testing.T) {
			h, w := surplusDelete(t)
			for _, n := range []string{"a", "b"} {
				h.apply(fsm.CmdMarkNodeDead, fsm.CommandMarkNodeDead{NodeID: n, UpdatedAt: t0})
				h.evict("c1", n)
			}
			h.apply(fsm.CmdMarkChunkLost, fsm.CommandMarkChunkLost{ChunkID: "c1"})
			if recoverOn != "" {
				h.apply(fsm.CmdMarkChunkRecovered, fsm.CommandMarkChunkRecovered{ChunkID: "c1", NodeID: recoverOn})
				require.Equal(t, fsm.ChunkStatusComplete, h.chunk("c1").Status)
			}

			require.Contains(t, w.deletes["c"], "c1", "the delete is still queued")
			assert.Empty(t, w.TakeDeletes("c", 10), "c's copy is kept")
		})
	}
}

func TestWorker_TakeDeletesKeepsCopyListedSinceApply(t *testing.T) {
	h, w := surplusDelete(t)
	h.apply(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: "c1", NodeID: "c"}) // e.g. a repair landed on c

	assert.Empty(t, w.TakeDeletes("c", 10))
}

func TestWorker_TakeDeletesFillsTheLimitPastDroppedOnes(t *testing.T) {
	h, w := surplusDelete(t)
	w.SubmitIncremental("c", []string{"o1", "o2"}, nil)
	w.Drain()
	h.apply(fsm.CmdAddChunkReplica, fsm.CommandAddChunkReplica{ChunkID: "c1", NodeID: "c"})

	assert.Equal(t, []string{"o1", "o2"}, w.TakeDeletes("c", 2), "c1 is dropped, the next ones fill in")
}

func TestWorker_FullReportAndDeathDropPendingDeletes(t *testing.T) {
	_, w := surplusDelete(t)
	w.SubmitFull("c", nil, t0)
	assert.Empty(t, w.TakeDeletes("c", 10), "superseded by the full report")

	w.SubmitIncremental("c", []string{"orphan"}, nil)
	w.Drain()
	w.DropDeletes("c")
	assert.Empty(t, w.TakeDeletes("c", 10))
}
