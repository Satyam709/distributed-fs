package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/leadership"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The node RPCs a storage node sends (RegisterNode, Heartbeat,
// ReportRepairResult) read the FSM before they act. On a newly elected
// leader that has not yet applied the entries an earlier leader committed,
// such a read is stale: a repair report finds no job (NotFound, which the
// storage node treats as final) or an earlier dispatch of it (ignored), a
// heartbeat finds no node (NotFound, forcing a re-registration), and a
// registration's requeue of the node's lost repair jobs is skipped. Each
// must wait, once per term, for the FSM to catch up.

// readyProposer reports leadership as the app's proposer does: only once
// the leader has caught up (see leadership.Readiness).
type readyProposer struct {
	r     *raft.Raft
	ready *leadership.Readiness
}

func (p readyProposer) IsLeader() bool { return p.ready.IsLeader() }

func (p readyProposer) Propose(cmd fsm.MetadataCommand) error { return fsm.Propose(p.r, cmd) }

// newCatchingUpHandler returns a handler on a single-node raft over a
// heldFSM, wired like the app's: the scheduler, watcher and report worker
// act only once a Readiness shared with the handler has caught up, which
// nothing has done yet in this term.
func newCatchingUpHandler(t *testing.T) (*MetadataServiceHandler, *heldFSM) {
	t.Helper()
	logger := logging.NewCLogger()
	m, r := newHeldRaft(t, logger)
	ready := leadership.NewReadiness(r, time.Second)
	p := readyProposer{r: r, ready: ready}
	rs := scheduler.NewRepairScheduler(p, m.MetadataFSM, nil, nil, scheduler.SchedulerConfig{ReplicationFactor: 2})
	h := NewMetadataServiceHandler(&HandlerDeps{
		Raft:              r,
		FSM:               m.MetadataFSM,
		Ready:             ready,
		Scheduler:         rs,
		Watcher:           watcher.NewNodeWatcher(m.MetadataFSM, p, rs, watcher.WatcherConfig{}),
		Reports:           reconcile.NewWorker(reconcile.NewReconciler(m.MetadataFSM, p, rs, 2)),
		TargetPlacement:   placement.MostFreeSpaceStrategy{},
		Logger:            logger,
		ReplicationFactor: 1,
		MinWriteReplicas:  1,
		DeleteBatchLimit:  10,
	})
	return h, m
}

// applyHeld holds the FSM and commits cmds behind the hold: they are in
// the raft log, committed, but not applied. It returns a channel that
// yields the first commit error, or nil once all have applied.
func applyHeld(t *testing.T, h *MetadataServiceHandler, m *heldFSM, cmds ...fsm.MetadataCommand) <-chan error {
	t.Helper()
	m.Hold()
	futures := make([]raft.ApplyFuture, 0, len(cmds))
	for _, cmd := range cmds {
		data, err := json.Marshal(cmd)
		require.NoError(t, err)
		futures = append(futures, h.deps.Raft.Apply(data, 5*time.Second))
	}
	select {
	case <-m.waiting: // committed (raft hands the FSM committed entries only), not applied
	case <-time.After(5 * time.Second):
		t.Fatal("the held entries never reached the FSM")
	}
	done := make(chan error, 1)
	go func() {
		for _, f := range futures {
			if err := f.Error(); err != nil {
				done <- err
				return
			}
			if resp, ok := f.Response().(error); ok && resp != nil {
				done <- resp
				return
			}
		}
		done <- nil
	}()
	return done
}

// mustWait runs call in the background and fails the test if it returns
// within 200 ms; otherwise it returns a channel for call's error.
func mustWait(t *testing.T, call func() error) <-chan error {
	t.Helper()
	answer := make(chan error, 1)
	go func() { answer <- call() }()
	select {
	case err := <-answer:
		t.Fatalf("the RPC answered before the FSM caught up: err=%v", err)
	case <-time.After(200 * time.Millisecond):
	}
	return answer
}

// TestReportRepairResult_WaitsForCommittedEntriesOfEarlierLeaders: the
// repair job and its dispatch are committed but not applied, as on a new
// leader. The report must wait for them and then be recorded, not answered
// NotFound (or dropped as stale).
func TestReportRepairResult_WaitsForCommittedEntriesOfEarlierLeaders(t *testing.T) {
	h, m := newCatchingUpHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	registerNode(t, h, "node-c", "10.0.0.3:4000")
	createCompleteFile(t, h, "a") // ck-a on node-a

	committed := applyHeld(t, h, m,
		mustCommand(t, fsm.CmdCreateRepairJob, fsm.CommandCreateRepairJob{
			JobID: "job-1", ChunkID: "ck-a", SourceNode: "node-a", TargetNode: "node-c", CreatedAt: time.Now(),
		}),
		mustCommand(t, fsm.CmdUpdateRepairJob, fsm.CommandUpdateRepairJob{
			JobID: "job-1", FromStatus: fsm.RepairStatusPending, Status: fsm.RepairStatusInProgress,
			DispatchedAt: time.Now(), UpdatedAt: time.Now(),
		}),
	)
	answer := mustWait(t, func() error {
		_, err := h.ReportRepairResult(context.Background(), &pb.ReportRepairResultRequest{
			JobId: "job-1", TargetNodeId: "node-c", DispatchToken: 1, JobSucceed: true,
		})
		return err
	})

	m.Release()
	require.NoError(t, <-committed)
	require.NoError(t, <-answer)
	job, err := h.deps.FSM.GetRepairJob("job-1")
	require.NoError(t, err)
	assert.Equal(t, fsm.RepairStatusDone, job.Status, "the report was recorded")
	assert.ElementsMatch(t, []string{"node-a", "node-c"}, replicasOf(t, h, "ck-a"))
}

// TestHeartbeat_WaitsForCommittedEntriesOfEarlierLeaders: the node's
// registration is committed but not applied. The heartbeat must not answer
// NotFound, which would force the node to register again.
func TestHeartbeat_WaitsForCommittedEntriesOfEarlierLeaders(t *testing.T) {
	h, m := newCatchingUpHandler(t)

	committed := applyHeld(t, h, m, mustCommand(t, fsm.CmdRegisterNode, fsm.CommandRegisterNode{
		NodeID: "node-a", Address: "10.0.0.1:4000", FreeSpace: 1 << 40, CreatedAt: time.Now(),
	}))
	answer := mustWait(t, func() error {
		_, err := h.Heartbeat(context.Background(), &pb.HeartbeatRequest{NodeId: "node-a"})
		return err
	})

	m.Release()
	require.NoError(t, <-committed)
	require.NoError(t, <-answer)
}

// TestRegisterNode_RequeuesLostSourceJobsBeforeCatchUp: a source node
// restarts and registers with a leader that has not caught up yet (the
// app catches up in the background on winning the election). Its lost
// in-progress job must still be requeued, not left for JobTimeout.
func TestRegisterNode_RequeuesLostSourceJobsBeforeCatchUp(t *testing.T) {
	h, _ := newCatchingUpHandler(t)
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	registerNode(t, h, "node-c", "10.0.0.3:4000")
	createCompleteFile(t, h, "a")
	require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdCreateRepairJob, fsm.CommandCreateRepairJob{
		JobID: "job-1", ChunkID: "ck-a", SourceNode: "node-a", TargetNode: "node-c", CreatedAt: time.Now(),
	})))
	require.NoError(t, fsm.Propose(h.deps.Raft, mustCommand(t, fsm.CmdUpdateRepairJob, fsm.CommandUpdateRepairJob{
		JobID: "job-1", FromStatus: fsm.RepairStatusPending, Status: fsm.RepairStatusInProgress,
		DispatchedAt: time.Now(), UpdatedAt: time.Now(),
	})))

	_, err := h.RegisterNode(context.Background(), &pb.RegisterNodeRequest{NodeId: "node-a", Address: "10.0.0.1:4000"})
	require.NoError(t, err)

	job, err := h.deps.FSM.GetRepairJob("job-1")
	require.NoError(t, err)
	assert.Equal(t, fsm.RepairStatusFailed, job.Status, "requeued through the retry path")
	assert.Zero(t, job.Attempts, "without spending an attempt")
}
