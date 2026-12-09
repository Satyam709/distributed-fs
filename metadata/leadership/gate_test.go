package leadership_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/gc"
	"github.com/satyam709/distributed-fs/metadata/leadership"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var t0 = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

// leaderRaft is a Raft that is leader in term 1 and whose barriers succeed.
type leaderRaft struct{}

func (leaderRaft) State() raft.RaftState             { return raft.Leader }
func (leaderRaft) CurrentTerm() uint64               { return 1 }
func (leaderRaft) Barrier(time.Duration) raft.Future { return okFuture{} }

type okFuture struct{}

func (okFuture) Error() error { return nil }

// gatedProposer is the metadata app's proposer: leadership is answered by
// a Readiness, and proposals are applied to the FSM.
type gatedProposer struct {
	*leadership.Readiness
	fsm *fsm.MetadataFSM

	mu    sync.Mutex
	count int
}

func (p *gatedProposer) Propose(cmd fsm.MetadataCommand) error {
	p.mu.Lock()
	p.count++
	p.mu.Unlock()
	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	if out := p.fsm.Apply(&raft.Log{Data: raw}); out != nil {
		if e, ok := out.(error); ok {
			return e
		}
	}
	return nil
}

func (p *gatedProposer) proposals() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.count
}

func apply(t *testing.T, m *fsm.MetadataFSM, typ fsm.MetadataCmdType, payload any) {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	cmd, err := json.Marshal(fsm.MetadataCommand{Type: typ, Payload: raw})
	require.NoError(t, err)
	require.Nil(t, m.Apply(&raft.Log{Data: cmd}))
}

// TestComponentsWaitForCatchUp checks that every leader-local component
// is idle while the leader's FSM may still be behind, and acts once it has
// caught up.
func TestComponentsWaitForCatchUp(t *testing.T) {
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	for _, id := range []string{"a", "b", "c", "d"} {
		apply(t, m, fsm.CmdRegisterNode, fsm.CommandRegisterNode{NodeID: id, Address: id + ":4000", FreeSpace: 100, CreatedAt: t0})
	}
	// An under-replicated chunk (for the scheduler and the reconciler)...
	apply(t, m, fsm.CmdCreateFile, fsm.CommandCreateFile{FileID: "f1", FileName: "f1", ChunkIDs: []string{"c1"}, FileSize: 1, ChunkSize: 1, CreatedAt: t0})
	apply(t, m, fsm.CmdCommitChunk, fsm.CommandCommitChunk{ChunkID: "c1", FileID: "f1", NodeIDs: []string{"a", "b"}, Checksum: []byte("s"), Size: 1, CommittedAt: t0})
	apply(t, m, fsm.CmdCommitFile, fsm.CommandCommitFile{FileID: "f1", FileSize: 1, UpdatedAt: t0})
	// ...and an abandoned upload (for the collector).
	apply(t, m, fsm.CmdCreateFile, fsm.CommandCreateFile{FileID: "f2", FileName: "f2", ChunkIDs: []string{"c2"}, FileSize: 1, ChunkSize: 1, CreatedAt: t0})

	now := t0.Add(24 * time.Hour)
	clock := func() time.Time { return now }
	ready := leadership.NewReadiness(leaderRaft{}, time.Second)
	prop := &gatedProposer{Readiness: ready, fsm: m}

	sched := scheduler.NewRepairScheduler(prop, m, placement.LeastLoadedStrategy{}, placement.MostFreeSpaceStrategy{},
		scheduler.SchedulerConfig{ReplicationFactor: 3, MaxAttempts: 3, TickInterval: time.Second,
			JobTimeout: time.Minute, RescanInterval: time.Minute, DoneRetention: time.Hour, Now: clock})
	nw := watcher.NewNodeWatcher(m, prop, sched, watcher.WatcherConfig{
		SuspectTimeout: time.Second, DeadTimeout: 2 * time.Second, Interval: time.Second, Now: clock})
	collector := gc.NewCollector(m, prop, gc.Config{UploadLeaseTTL: time.Hour, Interval: time.Second, Now: clock})
	reports := reconcile.NewWorker(reconcile.NewReconciler(m, prop, sched, 3))

	runAll := func() {
		nw.Sweep()
		sched.Tick()
		collector.Tick()
		reports.SubmitIncremental("a", nil, []string{"c1"})
		reports.Drain()
	}

	runAll()
	assert.Zero(t, prop.proposals(), "nothing acts before the leader caught up")

	require.True(t, ready.CatchUp(context.Background()))
	runAll()
	// Past the watcher's grace period only d, which never heartbeats, dies.
	now = now.Add(time.Minute)
	for _, id := range []string{"a", "b", "c"} {
		nw.Observe(id)
	}
	nw.Sweep()

	assert.NotEmpty(t, m.ActiveRepairJobs("c1"), "the scheduler planned the chunk")
	_, err := m.GetFile("f2")
	assert.ErrorIs(t, err, fsm.ErrFileNotFound, "the collector deleted the upload")
	ck, err := m.GetChunk("c1")
	require.NoError(t, err)
	assert.NotContains(t, ck.Replicas, "a", "the reconciler applied the report")
	n, err := m.GetNode("d")
	require.NoError(t, err)
	assert.Equal(t, fsm.NodeStatusDead, n.Status, "the watcher swept")
}
