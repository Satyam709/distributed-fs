package reconcile

import (
	"context"
	"fmt"
	"testing"
	"time"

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

	for i := 0; i <= maxQueuedReports; i++ {
		w.SubmitIncremental("a", []string{fmt.Sprintf("o%d", i)}, []string{"c1"})
	}
	w.Drain()

	assert.Equal(t, []string{"a", "b", "c"}, h.chunk("c1").Replicas, "the overflowing queue was dropped")
	assert.Empty(t, w.TakeDeletes("a", 1000))
	assert.True(t, w.TakeFullReportRequest("a"))
	assert.False(t, w.TakeFullReportRequest("a"), "asked once")

	for i := 0; i <= maxQueuedReports; i++ {
		w.SubmitIncremental("b", nil, nil)
	}
	w.SubmitFull("b", nil, t0)
	assert.False(t, w.TakeFullReportRequest("b"), "a full report answers the request")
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
