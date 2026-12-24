package console

import (
	"testing"

	"github.com/stretchr/testify/require"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
)

// snap builds a Snapshot with the given leader, term, storage node
// statuses (node ID -> status) and repair jobs.
func snap(leader string, term uint64, nodes map[string]string, repairs ...*pb_meta.RepairJobInfo) *Snapshot {
	cs := &pb_meta.ClusterStatusResponse{
		Raft:        &pb_meta.RaftStatus{LeaderId: leader, Term: term},
		ChunkHealth: &pb_meta.ChunkHealth{},
	}
	for id, st := range nodes {
		cs.StorageNodes = append(cs.StorageNodes, &pb_meta.StorageNodeStatus{NodeId: id, Status: st})
	}
	return &Snapshot{Cluster: cs, Repairs: repairs}
}

func job(id, status string) *pb_meta.RepairJobInfo {
	return &pb_meta.RepairJobInfo{
		JobId: id, ChunkId: "chunk-" + id, SourceNodeId: "src", TargetNodeId: "dst", Status: status,
	}
}

func eventTypes(evs []Event) []string {
	out := make([]string, len(evs))
	for i, e := range evs {
		out[i] = e.Type
	}
	return out
}

func TestDiff_NilPrevNoEvents(t *testing.T) {
	next := snap("m1", 1, map[string]string{"s1": "alive"}, job("j1", "in-progress"))
	require.Empty(t, Diff(nil, next))
}

func TestDiff_NodeStatusAndLeader(t *testing.T) {
	prev := snap("m1", 1, map[string]string{"s1": "alive", "s2": "alive"})
	next := snap("m2", 2, map[string]string{"s1": "suspect", "s2": "alive"})

	evs := Diff(prev, next)
	require.Equal(t, []string{"node_status_changed", "leader_changed"}, eventTypes(evs))
	require.Equal(t, map[string]any{"node_id": "s1", "from": "alive", "to": "suspect"}, evs[0].Data)
	require.Equal(t, map[string]any{"from": "m1", "to": "m2", "term": uint64(2)}, evs[1].Data)
}

func TestDiff_NodeAddedRemoved(t *testing.T) {
	prev := snap("m1", 1, map[string]string{"s1": "alive"})
	next := snap("m1", 1, map[string]string{"s2": "alive"})

	evs := Diff(prev, next)
	require.Equal(t, []string{"node_removed", "node_added"}, eventTypes(evs))
	require.Equal(t, map[string]any{"node_id": "s1"}, evs[0].Data)
	require.Equal(t, map[string]any{"node_id": "s2"}, evs[1].Data)
}

func TestDiff_RepairLifecycle(t *testing.T) {
	base := snap("m1", 1, nil)

	pending := snap("m1", 1, nil, job("j1", "pending"))
	require.Empty(t, Diff(base, pending), "absent -> pending")

	running := snap("m1", 1, nil, job("j1", "in-progress"))
	evs := Diff(pending, running)
	require.Equal(t, []string{"repair_started"}, eventTypes(evs))
	require.Equal(t, map[string]any{
		"job_id": "j1", "chunk_id": "chunk-j1", "source_node_id": "src", "target_node_id": "dst",
	}, evs[0].Data)

	done := snap("m1", 1, nil, job("j1", "done"))
	evs = Diff(running, done)
	require.Equal(t, []string{"repair_finished"}, eventTypes(evs))
	require.Equal(t, map[string]any{
		"job_id": "j1", "chunk_id": "chunk-j1", "source_node_id": "src", "target_node_id": "dst", "status": "done",
	}, evs[0].Data)

	require.Empty(t, Diff(done, done), "unchanged")
}

func TestDiff_RepairFirstSeen(t *testing.T) {
	base := snap("m1", 1, nil)

	evs := Diff(base, snap("m1", 1, nil, job("j1", "in-progress")))
	require.Equal(t, []string{"repair_started"}, eventTypes(evs))

	for _, st := range []string{"done", "abandoned"} {
		evs = Diff(base, snap("m1", 1, nil, job("j1", st)))
		require.Equal(t, []string{"repair_finished"}, eventTypes(evs), st)
		require.Equal(t, st, evs[0].Data["status"])
	}

	require.Empty(t, Diff(base, snap("m1", 1, nil, job("j1", "failed"))), "failed is retryable, not terminal")
}

// A failed attempt is retried by the scheduler: failed emits nothing, and
// the retry going back in-progress emits repair_started again.
func TestDiff_RepairFailedIsRetried(t *testing.T) {
	running := snap("m1", 1, nil, job("j1", "in-progress"))
	failed := snap("m1", 1, nil, job("j1", "failed"))
	require.Empty(t, Diff(running, failed))

	evs := Diff(failed, running)
	require.Equal(t, []string{"repair_started"}, eventTypes(evs))
	require.Equal(t, "j1", evs[0].Data["job_id"])

	evs = Diff(running, snap("m1", 1, nil, job("j1", "abandoned")))
	require.Equal(t, []string{"repair_finished"}, eventTypes(evs))
	require.Equal(t, "abandoned", evs[0].Data["status"])
}

func TestDiff_HealthChanged(t *testing.T) {
	prev := snap("m1", 1, nil)
	next := snap("m1", 1, nil)
	next.Cluster.ChunkHealth = &pb_meta.ChunkHealth{Healthy: 5, UnderReplicated: 2, Lost: 1, Allocated: 9}

	evs := Diff(prev, next)
	require.Equal(t, []string{"health_changed"}, eventTypes(evs))
	require.Equal(t, map[string]any{"healthy": int64(5), "under_replicated": int64(2), "lost": int64(1)}, evs[0].Data)

	// Counts outside healthy/under-replicated/lost do not matter.
	next2 := snap("m1", 1, nil)
	next2.Cluster.ChunkHealth = &pb_meta.ChunkHealth{Healthy: 5, UnderReplicated: 2, Lost: 1, Allocated: 100}
	require.Empty(t, Diff(next, next2))
}

func TestDiff_DeterministicOrder(t *testing.T) {
	prev := snap("m1", 1, map[string]string{"s3": "alive", "s1": "alive", "s2": "alive"},
		job("j2", "pending"), job("j1", "pending"))
	next := snap("m2", 2, map[string]string{"s2": "dead", "s1": "suspect", "s4": "alive"},
		job("j2", "in-progress"), job("j3", "done"), job("j1", "in-progress"))
	next.Cluster.ChunkHealth = &pb_meta.ChunkHealth{UnderReplicated: 3}

	want := []string{
		"node_status_changed", // s1
		"node_status_changed", // s2
		"node_removed",        // s3
		"node_added",          // s4
		"leader_changed",
		"repair_started",  // j1
		"repair_started",  // j2
		"repair_finished", // j3
		"health_changed",
	}
	for range 20 {
		evs := Diff(prev, next)
		require.Equal(t, want, eventTypes(evs))
		require.Equal(t, "s1", evs[0].Data["node_id"])
		require.Equal(t, "s2", evs[1].Data["node_id"])
		require.Equal(t, "s3", evs[2].Data["node_id"])
		require.Equal(t, "s4", evs[3].Data["node_id"])
		require.Equal(t, "j1", evs[5].Data["job_id"])
		require.Equal(t, "j2", evs[6].Data["job_id"])
		require.Equal(t, "j3", evs[7].Data["job_id"])
	}
}
