package gc

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var t0 = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

// applyingProposer records proposed commands and applies them to a real FSM.
type applyingProposer struct {
	fsm *fsm.MetadataFSM

	mu       sync.Mutex
	leader   bool
	proposed []fsm.MetadataCommand
	// beforeApply, when set, runs before each proposal is applied: it
	// stands in for entries committed between a decision and its proposal.
	beforeApply func()
}

func (p *applyingProposer) IsLeader() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.leader
}

func (p *applyingProposer) Propose(cmd fsm.MetadataCommand) error {
	p.mu.Lock()
	p.proposed = append(p.proposed, cmd)
	hook := p.beforeApply
	p.mu.Unlock()
	if hook != nil {
		hook()
	}
	return apply(p.fsm, cmd)
}

// deletedFileIDs returns the file IDs of the proposed CmdDeleteFile commands.
func (p *applyingProposer) deletedFileIDs(t *testing.T) []string {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	var ids []string
	for _, cmd := range p.proposed {
		require.Equal(t, fsm.CmdDeleteFile, cmd.Type)
		var del fsm.CommandDeleteFile
		require.NoError(t, json.Unmarshal(cmd.Payload, &del))
		ids = append(ids, del.FileID)
	}
	return ids
}

func apply(m *fsm.MetadataFSM, cmd fsm.MetadataCommand) error {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	if out := m.Apply(&raft.Log{Data: raw}); out != nil {
		if e, ok := out.(error); ok {
			return e
		}
	}
	return nil
}

type harness struct {
	fsm  *fsm.MetadataFSM
	prop *applyingProposer
	now  time.Time
	c    *Collector
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	m := fsm.NewEmptyMetadataFsm(logging.NewCLogger())
	h := &harness{fsm: m, prop: &applyingProposer{fsm: m, leader: true}, now: t0}
	h.c = NewCollector(m, h.prop, Config{
		UploadLeaseTTL: time.Hour,
		Interval:       time.Second,
		Now:            func() time.Time { return h.now },
	})
	return h
}

// createUpload starts an upload of a one-chunk file at createdAt.
func (h *harness) createUpload(t *testing.T, fileID string, createdAt time.Time) {
	t.Helper()
	payload, err := json.Marshal(fsm.CommandCreateFile{
		FileID: fileID, FileName: fileID + ".bin", ChunkIDs: []string{fileID + "-c1"},
		FileSize: 1, ChunkSize: 1, CreatedAt: createdAt,
	})
	require.NoError(t, err)
	require.NoError(t, apply(h.fsm, fsm.MetadataCommand{Type: fsm.CmdCreateFile, Payload: payload}))
}

// applyCmd applies a command to the FSM directly, as another client would.
func (h *harness) applyCmd(t *testing.T, typ fsm.MetadataCmdType, cmd any) {
	t.Helper()
	payload, err := json.Marshal(cmd)
	require.NoError(t, err)
	require.NoError(t, apply(h.fsm, fsm.MetadataCommand{Type: typ, Payload: payload}))
}

// commitChunk commits the upload's chunk at committedAt.
func (h *harness) commitChunk(t *testing.T, fileID string, committedAt time.Time) {
	t.Helper()
	h.applyCmd(t, fsm.CmdRegisterNode, fsm.CommandRegisterNode{NodeID: "n1", Address: "n1:4000", CreatedAt: t0})
	h.applyCmd(t, fsm.CmdCommitChunk, fsm.CommandCommitChunk{
		ChunkID: fileID + "-c1", FileID: fileID, NodeIDs: []string{"n1"},
		Checksum: []byte("sum"), Size: 1, CommittedAt: committedAt,
	})
}

func TestTick_CommitRacingCollectionKeepsFile(t *testing.T) {
	h := newHarness(t)
	h.createUpload(t, "f1", t0)
	h.commitChunk(t, "f1", t0)
	// The client commits the file after the collector read the expired
	// uploads but before its delete is applied.
	h.prop.beforeApply = func() {
		h.applyCmd(t, fsm.CmdCommitFile, fsm.CommandCommitFile{FileID: "f1", FileSize: 1, UpdatedAt: t0.Add(61 * time.Minute)})
	}

	h.now = t0.Add(61 * time.Minute)
	h.c.Tick()

	require.Equal(t, []string{"f1"}, h.prop.deletedFileIDs(t), "the collector raced the commit")
	f, err := h.fsm.GetFile("f1")
	require.NoError(t, err)
	assert.Equal(t, fsm.FileStatusComplete, f.Status, "an acknowledged commit is never undone")
}

func TestTick_LeaseRunsFromLastActivity(t *testing.T) {
	h := newHarness(t)
	h.createUpload(t, "f1", t0)
	h.commitChunk(t, "f1", t0.Add(50*time.Minute))

	h.now = t0.Add(61 * time.Minute)
	h.c.Tick()
	assert.Empty(t, h.prop.deletedFileIDs(t), "a committed chunk renews the lease")

	h.now = t0.Add(111 * time.Minute)
	h.c.Tick()
	assert.Equal(t, []string{"f1"}, h.prop.deletedFileIDs(t), "idle for longer than the lease")
}

func TestTick_ExpiresAbandonedUploads(t *testing.T) {
	h := newHarness(t)
	h.createUpload(t, "f1", t0)

	h.now = t0.Add(61 * time.Minute)
	h.c.Tick()

	assert.Equal(t, []string{"f1"}, h.prop.deletedFileIDs(t))
	_, err := h.fsm.GetFile("f1")
	assert.ErrorIs(t, err, fsm.ErrFileNotFound, "a file with no replicas is purged at once")
	_, err = h.fsm.GetChunk("f1-c1")
	assert.ErrorIs(t, err, fsm.ErrChunkNotFound)
}

func TestTick_KeepsFreshUploads(t *testing.T) {
	h := newHarness(t)
	h.createUpload(t, "f1", t0)

	h.now = t0.Add(59 * time.Minute)
	h.c.Tick()

	assert.Empty(t, h.prop.deletedFileIDs(t))
	f, err := h.fsm.GetFile("f1")
	require.NoError(t, err)
	assert.Equal(t, fsm.FileStatusCreating, f.Status)
}

func TestTick_NoopWhenNotLeader(t *testing.T) {
	h := newHarness(t)
	h.createUpload(t, "f1", t0)
	h.prop.leader = false

	h.now = t0.Add(2 * time.Hour)
	h.c.Tick()

	assert.Empty(t, h.prop.deletedFileIDs(t))
}

func TestStartStop(t *testing.T) {
	h := newHarness(t)
	h.createUpload(t, "f1", t0)
	h.now = t0.Add(2 * time.Hour)

	h.c.Start(t.Context())
	require.Eventually(t, func() bool {
		_, err := h.fsm.GetFile("f1")
		return err != nil
	}, 5*time.Second, 10*time.Millisecond, "the loop expires the upload")
	h.c.Stop()
	h.c.Stop() // idempotent
}
