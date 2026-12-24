package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/leadership"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// heldFSM is a MetadataFSM whose Apply waits while it is held, so an entry
// can be committed in the raft log yet not applied to the FSM.
type heldFSM struct {
	*fsm.MetadataFSM
	mu      sync.Mutex
	hold    chan struct{} // nil while not held
	waiting chan struct{} // receives once an Apply waits on hold
}

func (f *heldFSM) Apply(l *raft.Log) any {
	f.mu.Lock()
	hold, waiting := f.hold, f.waiting
	f.mu.Unlock()
	if hold != nil {
		select {
		case waiting <- struct{}{}:
		default:
		}
		<-hold
	}
	return f.MetadataFSM.Apply(l)
}

func (f *heldFSM) Hold() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hold = make(chan struct{})
	f.waiting = make(chan struct{}, 1)
}

// Release lets Apply go on; it is a no-op when not held.
func (f *heldFSM) Release() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.hold != nil {
		close(f.hold)
		f.hold = nil
	}
}

// newHeldRaft starts a one-node in-memory raft cluster over a heldFSM and
// returns once the node leads.
func newHeldRaft(t *testing.T, logger *logging.CLogger) (*heldFSM, *raft.Raft) {
	t.Helper()
	m := &heldFSM{MetadataFSM: fsm.NewEmptyMetadataFsm(logger)}

	cfg := raft.DefaultConfig()
	cfg.LocalID = "node-1"
	cfg.HeartbeatTimeout = 50 * time.Millisecond
	cfg.ElectionTimeout = 50 * time.Millisecond
	cfg.LeaderLeaseTimeout = 50 * time.Millisecond
	cfg.CommitTimeout = 5 * time.Millisecond
	addr, trans := raft.NewInmemTransport("")
	r, err := raft.NewRaft(cfg, m, raft.NewInmemStore(), raft.NewInmemStore(), raft.NewInmemSnapshotStore(), trans)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Shutdown().Error() })
	t.Cleanup(m.Release) // first: Shutdown waits for a held Apply
	require.NoError(t, r.BootstrapCluster(raft.Configuration{
		Servers: []raft.Server{{ID: cfg.LocalID, Address: addr}},
	}).Error())
	require.Eventually(t, func() bool { return r.State() == raft.Leader }, 5*time.Second, 10*time.Millisecond)
	return m, r
}

// TestReads_WaitForCommittedEntriesOfEarlierLeaders is the regression test
// for a stale read the chaos harness found (mixed, seed 1): a metadata node
// restarted from its snapshot, won the next election and, having confirmed
// its leadership with VerifyLeader, answered a Stat from its FSM before
// applying the entries an earlier leader had committed and acknowledged. It
// returned a file deleted 10 s before.
//
// Here the leader's FSM is held behind a committed Delete. The first read of
// the term must wait for the FSM to catch up and must not see the file.
func TestReads_WaitForCommittedEntriesOfEarlierLeaders(t *testing.T) {
	logger := logging.NewCLogger()
	m, r := newHeldRaft(t, logger)

	h := NewMetadataServiceHandler(&HandlerDeps{
		Raft: r, FSM: m.MetadataFSM, Ready: leadership.NewReadiness(r, time.Second), TargetPlacement: placement.MostFreeSpaceStrategy{},
		Logger: logger, ReplicationFactor: 1, MinWriteReplicas: 1,
	})
	registerNode(t, h, "node-a", "10.0.0.1:4000")
	fileID := createCompleteFile(t, h, "a") // no read yet in this term

	// Commit a Delete the FSM cannot apply yet.
	m.Hold()
	deleted := make(chan error, 1)
	go func() {
		deleted <- fsm.Propose(r, mustCommand(t, fsm.CmdDeleteFile, fsm.CommandDeleteFile{FileID: fileID, UpdatedAt: time.Now()}))
	}()
	select {
	case <-m.waiting: // committed (raft hands the FSM committed entries only), not applied
	case <-time.After(5 * time.Second):
		t.Fatal("the Delete never reached the FSM")
	}

	type answer struct {
		resp *pb.GetFileResponse
		err  error
	}
	read := make(chan answer, 1)
	go func() {
		resp, err := h.StatFile(context.Background(), &pb.StatFileRequest{FileName: "a"})
		read <- answer{resp, err}
	}()
	select {
	case a := <-read:
		t.Fatalf("the read did not wait for the committed Delete: resp=%v err=%v", a.resp, a.err)
	case <-time.After(200 * time.Millisecond):
	}

	m.Release()
	require.NoError(t, <-deleted)
	a := <-read
	assert.Equal(t, codes.NotFound, status.Code(a.err), "resp=%v err=%v", a.resp, a.err)

	// Later reads in the term need no barrier and see the same state.
	_, err := h.StatFile(context.Background(), &pb.StatFileRequest{FileName: "a"})
	assert.Equal(t, codes.NotFound, status.Code(err))
}
