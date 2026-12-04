package fsm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/internal/chunking"
	"github.com/satyam709/distributed-fs/internal/logging"
)

// MetadataFSM is the core finite-state machine that holds all metadata
// for the distributed file system. It implements the raft.FSM interface
// and is the single source of truth for file, chunk, node, and repair-job
// state. All mutations flow through Apply() via Raft log entries, ensuring
// deterministic replicated state across the cluster.
//
// Each registry has its own RWMutex to allow concurrent reads while
// serialising writes. Read methods acquire an RLock; Apply handlers
// acquire a write Lock only on the registries they mutate.
type MetadataFSM struct {
	logger            *logging.CLogger
	fiMutex           sync.RWMutex
	fileIndex         map[string]*FileRecord // file_id → file metadata
	nameIndex         map[string]string      // filename → file_id of non-deleted files; derived, not snapshotted
	crMutex           sync.RWMutex
	chunkRegistry     map[string]*ChunkRecord // chunk_id → chunk metadata + replica list
	nrMutex           sync.RWMutex
	nodeRegistry      map[string]*NodeEntry // node_id → storage-node info + status
	jrMutex           sync.RWMutex
	repairJobRegistry map[string]*RepairJob // job_id → repair job state
	mnMutex           sync.RWMutex
	mdNodeRegistry    map[string]*MetadataNodeEntry // raft_addr → metadata node info
}

var _ raft.FSMSnapshot = &MetadataFSMSnapshot{}

// SnapshotVersion is the current on-disk snapshot format. Snapshots written
// before versioning existed carry no version field and are treated as 1.
const SnapshotVersion = 2

type MetadataFSMSnapshot struct {
	Version           int                          `json:"version"`
	FileIndex         map[string]FileRecord        `json:"file_index"`
	ChunkRegistry     map[string]ChunkRecord       `json:"chunk_registry"`
	NodeRegistry      map[string]NodeEntry         `json:"node_registry"`
	RepairJobRegistry map[string]RepairJob         `json:"repairjob_registry"`
	MDNodeRegistry    map[string]MetadataNodeEntry `json:"md_node_registry"`
}

// RestoreFSM constructs a new MetadataFSM from the snapshot's value-typed
// registries, cloning every entry. Pointer maps are rebuilt so that the returned FSM
// is ready for use by Apply() and the read methods.
func (fsms *MetadataFSMSnapshot) RestoreFSM(logger *logging.CLogger) *MetadataFSM {
	newFSM := &MetadataFSM{
		logger:            logger,
		fileIndex:         make(map[string]*FileRecord, len(fsms.FileIndex)),
		nameIndex:         make(map[string]string, len(fsms.FileIndex)),
		chunkRegistry:     make(map[string]*ChunkRecord, len(fsms.ChunkRegistry)),
		nodeRegistry:      make(map[string]*NodeEntry, len(fsms.NodeRegistry)),
		repairJobRegistry: make(map[string]*RepairJob, len(fsms.RepairJobRegistry)),
		mdNodeRegistry:    make(map[string]*MetadataNodeEntry, len(fsms.MDNodeRegistry)),
	}

	for k, v := range fsms.FileIndex {
		c := v.Clone() // each entry gets its own allocation and slices
		newFSM.fileIndex[k] = &c
	}
	newFSM.rebuildNameIndexLocked()
	for k, v := range fsms.ChunkRegistry {
		c := v.Clone()
		newFSM.chunkRegistry[k] = &c
	}
	for k, v := range fsms.NodeRegistry {
		c := v.Clone()
		newFSM.nodeRegistry[k] = &c
	}
	for k, v := range fsms.RepairJobRegistry {
		copy := v
		newFSM.repairJobRegistry[k] = &copy
	}
	for k, v := range fsms.MDNodeRegistry {
		copy := v
		newFSM.mdNodeRegistry[k] = &copy
	}

	return newFSM
}

// Persist serialises the entire snapshot to the given SnapshotSink.
// On success it closes the sink; on any error it cancels the sink to
// signal Raft that the snapshot should be discarded.
func (fsms *MetadataFSMSnapshot) Persist(sink raft.SnapshotSink) error {
	// Ensure the sink is properly finalised regardless of outcome.
	var err error
	defer func() {
		if err != nil {
			_ = sink.Cancel()
		}
	}()

	data, err := json.Marshal(fsms)
	if err != nil {
		return err
	}

	n, err := io.Copy(sink, bytes.NewReader(data))
	if err != nil {
		return err
	}
	if n != int64(len(data)) {
		err = errors.New("Persist: short write")
		return err
	}

	// Close the sink to signal success to Raft.
	err = sink.Close()
	return err
}

func (fsms *MetadataFSMSnapshot) Release() {
	// pass
}

// Sentinel errors returned by registry lookups.
var (
	ErrNodeNotFound         = errors.New("node does not exist")
	ErrFileNotFound         = errors.New("file does not exist")
	ErrChunkNotFound        = errors.New("chunk does not exist")
	ErrJobNotFound          = errors.New("job does not exist")
	ErrMetadataNodeNotFound = errors.New("metadata node does not exist")
)

// Sentinel errors for commands rejected by a file or chunk rule. Handlers
// wrap them with context; match them with errors.Is.
var (
	// ErrFileExists: CmdCreateFile reused an existing file ID.
	ErrFileExists = errors.New("file id already exists")
	// ErrNameExists: a non-deleted file already owns the requested name.
	ErrNameExists = errors.New("name already exists")
	// ErrChunkExists: CmdCreateFile reused a registered chunk ID.
	ErrChunkExists = errors.New("chunk id already exists")
	// ErrInvalidChunkSize: CmdCreateFile declared a zero chunk size.
	ErrInvalidChunkSize = errors.New("chunk size must be positive")
	// ErrChunkCountMismatch: the chunk list does not match the declared
	// file size (see chunking.ExpectedChunkCount).
	ErrChunkCountMismatch = errors.New("chunk count does not match file size")
	// ErrDuplicateChunkID: one chunk ID appears twice in a CmdCreateFile.
	ErrDuplicateChunkID = errors.New("duplicate chunk id in request")
	// ErrFileSizeMismatch: CmdCommitFile's size differs from the declared one.
	ErrFileSizeMismatch = errors.New("file size does not match declared size")
	// ErrChunksIncomplete: CmdCommitFile before every chunk is committed.
	ErrChunksIncomplete = errors.New("not all chunks are committed")
	// ErrChunkFileMismatch: CmdCommitChunk named a file that does not own
	// the chunk.
	ErrChunkFileMismatch = errors.New("chunk belongs to a different file")
	// ErrCommitConflict: the chunk or file is already committed with
	// different contents (checksum, or size for a file).
	ErrCommitConflict = errors.New("already committed with different contents")
	// ErrChunkNotCommittable: the chunk's status (e.g. lost) forbids a commit.
	ErrChunkNotCommittable = errors.New("chunk cannot be committed in its current state")
	// ErrTooFewReplicas: the first commit of a chunk resolved to fewer
	// replicas than CommandCommitChunk.MinReplicas.
	ErrTooFewReplicas = errors.New("too few replicas to commit the chunk")
	// ErrRepairJobConflict: a conditional CmdUpdateRepairJob found the job
	// in a status other than its FromStatus.
	ErrRepairJobConflict = errors.New("repair job is not in the expected status")
	// ErrEvictUnderReplicates: a conditional CmdEvictChunkFromNode would
	// leave the chunk with fewer durable replicas than it requires.
	ErrEvictUnderReplicates = errors.New("eviction would leave the chunk under-replicated")
)

// NewEmptyMetadataFsm creates a MetadataFSM with empty registries.
// This is the starting state for a fresh node; Raft will populate the
// FSM either by replaying committed log entries or by restoring a snapshot.
func NewEmptyMetadataFsm(logger *logging.CLogger) *MetadataFSM {
	return &MetadataFSM{
		logger:            logger,
		fileIndex:         map[string]*FileRecord{},
		nameIndex:         map[string]string{},
		chunkRegistry:     map[string]*ChunkRecord{},
		nodeRegistry:      map[string]*NodeEntry{},
		repairJobRegistry: map[string]*RepairJob{},
		mdNodeRegistry:    map[string]*MetadataNodeEntry{},
	}
}

// Apply is called by Raft on every committed log entry. It is the ONLY
// place where FSM state is mutated. The method deserialises the raw log
// bytes into a MetadataCommand, dispatches to the appropriate handler
// based on command type, and returns the handler result.
//
// Apply MUST be deterministic — given the same sequence of commands every
// FSM replica must produce identical state. No randomness, no calls to
// time.Now(); all timestamps are carried inside the command payload.
//
// By convention the return value is nil on success or an error on failure.
func (mfsm *MetadataFSM) Apply(rlog *raft.Log) interface{} {
	var cmd MetadataCommand
	if err := json.Unmarshal(rlog.Data, &cmd); err != nil {
		mfsm.logger.Error("Apply: failed to unmarshal MetadataCommand", err)
		return err
	}

	switch cmd.Type {

	// Node commands
	case CmdRegisterNode:
		var req CommandRegisterNode
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdRegisterNode(req)

	case CmdDeregisterNode:
		var req CommandDeregisterNode
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdDeregisterNode(req)

	case CmdMarkNodeDead:
		var req CommandMarkNodeDead
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdMarkNodeDead(req)

	case CmdMarkNodeSuspect:
		var req CommandMarkNodeSuspect
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdMarkNodeSuspect(req)

	case CmdMarkNodeAlive:
		var req CommandMarkNodeAlive
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdMarkNodeAlive(req)

	case CmdUpdateNodeSpace:
		var req CommandUpdateNodeSpace
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdUpdateNodeSpace(req)

	// File commands
	case CmdCreateFile:
		var req CommandCreateFile
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdCreateFile(req)

	case CmdCommitFile:
		var req CommandCommitFile
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdCommitFile(req)

	case CmdDeleteFile:
		var req CommandDeleteFile
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdDeleteFile(req)

	case CmdCommitChunk:
		var req CommandCommitChunk
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdCommitChunk(req)

	case CmdEvictChunkFromNode:
		var req CommandEvictChunkFromNode
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdEvictChunkFromNode(req)

	case CmdMarkChunkLost:
		var req CommandMarkChunkLost
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdMarkChunkLost(req)

	case CmdMarkChunkRecovered:
		var req CommandMarkChunkRecovered
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdMarkChunkRecovered(req)

	// Repair-job commands
	case CmdCreateRepairJob:
		var req CommandCreateRepairJob
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdCreateRepairJob(req)

	case CmdUpdateRepairJob:
		var req CommandUpdateRepairJob
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdUpdateRepairJob(req)

	case CmdPruneRepairJobs:
		var req CommandPruneRepairJobs
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdPruneRepairJobs(req)

	case CmdAddChunkReplica:
		var req CommandAddChunkReplica
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdAddChunkReplica(req)

	case CmdRegisterMetadataNode:
		var req CommandRegisterMetadataNode
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdRegisterMetadataNode(req)

	case CmdDeregisterMetadataNode:
		var req CommandDeregisterMetadataNode
		if err := json.Unmarshal(cmd.Payload, &req); err != nil {
			return err
		}
		return mfsm.handleCmdDeregisterMetadataNode(req)

	default:
		mfsm.logger.Error("Apply: unknown command type", nil, "type", cmd.Type)
		return errors.New("unknown command type")
	}
}

// Snapshot is called by Raft when it wants to compact the log.
// It must serialise the entire current FSM state into an FSMSnapshot.
// The implementation takes read locks, clones all registries into value
// maps (no slice is shared with live state), releases the locks, and then
// serialises the copies so that Apply is not blocked during the
// (potentially slow) serialisation.
func (mfsm *MetadataFSM) Snapshot() (raft.FSMSnapshot, error) {
	mfsm.crMutex.RLock()
	mfsm.fiMutex.RLock()
	mfsm.jrMutex.RLock()
	mfsm.nrMutex.RLock()
	mfsm.mnMutex.RLock()

	snap := &MetadataFSMSnapshot{
		Version:           SnapshotVersion,
		FileIndex:         make(map[string]FileRecord, len(mfsm.fileIndex)),
		ChunkRegistry:     make(map[string]ChunkRecord, len(mfsm.chunkRegistry)),
		NodeRegistry:      make(map[string]NodeEntry, len(mfsm.nodeRegistry)),
		RepairJobRegistry: make(map[string]RepairJob, len(mfsm.repairJobRegistry)),
		MDNodeRegistry:    make(map[string]MetadataNodeEntry, len(mfsm.mdNodeRegistry)),
	}
	for k, v := range mfsm.fileIndex {
		snap.FileIndex[k] = v.Clone()
	}
	for k, v := range mfsm.chunkRegistry {
		snap.ChunkRegistry[k] = v.Clone()
	}
	for k, v := range mfsm.nodeRegistry {
		snap.NodeRegistry[k] = v.Clone()
	}
	for k, v := range mfsm.repairJobRegistry {
		snap.RepairJobRegistry[k] = *v // flat struct, a value copy is a full copy
	}
	for k, v := range mfsm.mdNodeRegistry {
		snap.MDNodeRegistry[k] = *v
	}

	mfsm.crMutex.RUnlock()
	mfsm.fiMutex.RUnlock()
	mfsm.jrMutex.RUnlock()
	mfsm.nrMutex.RUnlock()
	mfsm.mnMutex.RUnlock()

	return snap, nil
}

// Restore is called by Raft on startup (when a snapshot exists) or when
// a lagging follower needs to catch up. It must completely replace the
// current FSM state with the contents of the snapshot.
func (mfsm *MetadataFSM) Restore(snapshot io.ReadCloser) error {
	defer func() {
		if err := snapshot.Close(); err != nil {
			mfsm.logger.Error("Restore: snapshot closure failed", err)
		}
	}()

	data, err := io.ReadAll(snapshot)
	if err != nil {
		return err
	}

	snap := &MetadataFSMSnapshot{}
	if err = json.Unmarshal(data, snap); err != nil {
		return err
	}
	// Snapshots written before versioning carry no version field.
	if snap.Version == 0 {
		snap.Version = 1
	}
	if snap.Version > SnapshotVersion {
		return fmt.Errorf("Restore: snapshot version %d is newer than supported version %d", snap.Version, SnapshotVersion)
	}

	// Rebuild pointer-typed registries from the snapshot.
	restored := snap.RestoreFSM(mfsm.logger)

	// Swap all registries under write locks.
	mfsm.fiMutex.Lock()
	mfsm.fileIndex = restored.fileIndex
	mfsm.nameIndex = restored.nameIndex
	mfsm.fiMutex.Unlock()

	mfsm.crMutex.Lock()
	mfsm.chunkRegistry = restored.chunkRegistry
	mfsm.crMutex.Unlock()

	mfsm.nrMutex.Lock()
	mfsm.nodeRegistry = restored.nodeRegistry
	mfsm.nrMutex.Unlock()

	mfsm.jrMutex.Lock()
	mfsm.repairJobRegistry = restored.repairJobRegistry
	mfsm.jrMutex.Unlock()

	mfsm.mnMutex.Lock()
	mfsm.mdNodeRegistry = restored.mdNodeRegistry
	mfsm.mnMutex.Unlock()

	return nil
}

// Command Handlers
//
// Each handler corresponds to exactly one MetadataCmdType constant.
// Handlers are the sole mutators of FSM state and are only called from
// Apply(). They must be deterministic — no time.Now(), no randomness.

// Locked accessors
//
// These return live pointers into the registries. The matching registry
// lock MUST be held by the caller (write lock if the pointer is mutated)
// and the pointer must not escape the critical section. Public getters
// return clones instead.

// fileLocked returns the live FileRecord for fileID. fiMutex must be held.
func (mfsm *MetadataFSM) fileLocked(fileID string) (*FileRecord, error) {
	file, ok := mfsm.fileIndex[fileID]
	if !ok {
		return nil, ErrFileNotFound
	}
	return file, nil
}

// rebuildNameIndexLocked recomputes nameIndex from fileIndex. fiMutex must be
// held (or the FSM not yet shared). If a restored snapshot somehow holds
// several live files with one name, the lowest file ID wins so every
// replica picks the same owner.
func (mfsm *MetadataFSM) rebuildNameIndexLocked() {
	idx := make(map[string]string, len(mfsm.fileIndex))
	for id, f := range mfsm.fileIndex {
		if f.Status == FileStatusDeleted {
			continue
		}
		if cur, ok := idx[f.Filename]; !ok || id < cur {
			idx[f.Filename] = id
		}
	}
	mfsm.nameIndex = idx
}

// chunkLocked returns the live ChunkRecord for chunkID. crMutex must be held.
func (mfsm *MetadataFSM) chunkLocked(chunkID string) (*ChunkRecord, error) {
	chunk, ok := mfsm.chunkRegistry[chunkID]
	if !ok {
		return nil, ErrChunkNotFound
	}
	return chunk, nil
}

// nodeLocked returns the live NodeEntry for nodeID. nrMutex must be held.
func (mfsm *MetadataFSM) nodeLocked(nodeID string) (*NodeEntry, error) {
	node, ok := mfsm.nodeRegistry[nodeID]
	if !ok {
		return nil, ErrNodeNotFound
	}
	return node, nil
}

// handleCmdRegisterNode adds a new storage node to the NodeRegistry or
// re-activates an existing one. If the node already exists its address,
// capacity, and status are updated (useful when a node restarts).
func (mfsm *MetadataFSM) handleCmdRegisterNode(req CommandRegisterNode) error {
	mfsm.nrMutex.Lock()
	defer mfsm.nrMutex.Unlock()

	node, err := mfsm.nodeLocked(req.NodeID)
	if err == nil {
		// Node already known — update it in place.
		mfsm.logger.Debug("CmdRegisterNode: node already exists... updating it")

		node.Address = req.Address
		node.Status = NodeStatusAlive
		node.FreeSpace = req.FreeSpace
		node.ChunkCount = req.ChunkCount
		node.UpdatedAt = req.CreatedAt
		node.Zone, node.Region, node.Geo = req.Location.Zone, req.Location.Region, req.Location.Geo
		return nil
	}

	// First time we see this node — create a fresh entry.
	mfsm.logger.Debug("cmdRegisterNode: registering new node ", slog.String("id", req.NodeID))
	mfsm.nodeRegistry[req.NodeID] = &NodeEntry{
		Address:      req.Address,
		NodeID:       req.NodeID,
		FreeSpace:    req.FreeSpace,
		RegisteredAt: req.CreatedAt,
		UpdatedAt:    req.CreatedAt,
		Status:       NodeStatusAlive,
		ChunkCount:   req.ChunkCount,
		Zone:         req.Location.Zone,
		Region:       req.Location.Region,
		Geo:          req.Location.Geo,
	}
	return nil
}

// handleCmdDeregisterNode marks a storage node as "draining".
// This is triggered by a graceful shutdown of the storage node.
// The NodeWatcher / RepairScheduler will subsequently handle
// migrating chunks off this node.
func (mfsm *MetadataFSM) handleCmdDeregisterNode(req CommandDeregisterNode) error {
	mfsm.nrMutex.Lock()
	defer mfsm.nrMutex.Unlock()
	node, err := mfsm.nodeLocked(req.NodeID)
	if err != nil {
		return errors.Join(errors.New("cmdDeregisterNode failed: "), err)
	}
	node.Status = NodeStatusDraining
	if node.UpdatedAt.Before(req.UpdatedAt) {
		node.UpdatedAt = req.UpdatedAt
	}
	return nil
}

// handleCmdMarkNodeDead transitions a node to the "dead" state.
// Triggered by the NodeWatcher when heartbeat timeout is exceeded.
// Once dead the node is excluded from placement eligibility and
// its chunks become candidates for re-replication. With ExpectStatus set,
// a node in any other status is left unchanged.
func (mfsm *MetadataFSM) handleCmdMarkNodeDead(req CommandMarkNodeDead) error {
	mfsm.nrMutex.Lock()
	defer mfsm.nrMutex.Unlock()
	node, err := mfsm.nodeLocked(req.NodeID)
	if err != nil {
		return errors.Join(errors.New("cmdMarkNodeDead failed: "), err)
	}
	if req.ExpectStatus != "" && node.Status != req.ExpectStatus {
		return nil
	}
	node.Status = NodeStatusDead
	if node.UpdatedAt.Before(req.UpdatedAt) {
		node.UpdatedAt = req.UpdatedAt
	}
	return nil
}

// handleCmdMarkNodeSuspect transitions an alive node to "suspect". Nodes
// that are dead, draining or already suspect are left unchanged, so a late
// suspect proposal can never resurrect or downgrade a node.
func (mfsm *MetadataFSM) handleCmdMarkNodeSuspect(req CommandMarkNodeSuspect) error {
	mfsm.nrMutex.Lock()
	defer mfsm.nrMutex.Unlock()
	node, err := mfsm.nodeLocked(req.NodeID)
	if err != nil {
		return errors.Join(errors.New("cmdMarkNodeSuspect failed: "), err)
	}
	if node.Status != NodeStatusAlive {
		return nil
	}
	node.Status = NodeStatusSuspect
	if node.UpdatedAt.Before(req.UpdatedAt) {
		node.UpdatedAt = req.UpdatedAt
	}
	return nil
}

// handleCmdMarkNodeAlive transitions a node back to "alive".
// Used during node re-registration after temporary failure.
func (mfsm *MetadataFSM) handleCmdMarkNodeAlive(req CommandMarkNodeAlive) error {
	mfsm.nrMutex.Lock()
	defer mfsm.nrMutex.Unlock()
	node, err := mfsm.nodeLocked(req.NodeID)
	if err != nil {
		return errors.Join(errors.New("cmdMarkNodeAlive failed: "), err)
	}
	// Only suspect and dead nodes are revived; draining must stay draining
	// and alive is already alive.
	if node.Status == NodeStatusSuspect || node.Status == NodeStatusDead {
		node.Status = NodeStatusAlive
	}
	if node.UpdatedAt.Before(req.UpdatedAt) {
		node.UpdatedAt = req.UpdatedAt
	}
	return nil
}

// handleCmdUpdateNodeSpace updates the free-space and chunk-count
// metrics for a storage node. This is proposed periodically from
// heartbeat data (not every heartbeat — roughly every Nth to avoid
// log spam).
func (mfsm *MetadataFSM) handleCmdUpdateNodeSpace(req CommandUpdateNodeSpace) error {
	mfsm.nrMutex.Lock()
	defer mfsm.nrMutex.Unlock()
	node, err := mfsm.nodeLocked(req.NodeID)
	if err != nil {
		return errors.Join(errors.New("cmdUpdateNodeSpace failed: "), err)
	}
	node.FreeSpace = req.FreeSpace
	node.ChunkCount = req.ChunkCount
	if node.UpdatedAt.Before(req.UpdatedAt) {
		node.UpdatedAt = req.UpdatedAt
	}
	return nil
}

// File command handlers

// handleCmdCreateFile records a new file in the FileIndex and creates
// stub ChunkRecords (status: allocated) in the ChunkRegistry.
//
// Both registries are locked for the whole operation (chunk registry
// first, matching the lock order used by Snapshot), and the insert is a
// two-pass operation on the ChunkRegistry:
//  1. Validate the request: the file ID and name are free, the chunk
//     count matches the declared size, and the chunk IDs are unique
//     and unregistered.
//  2. Insert the file, its name-index entry and all chunk records.
//
// The file starts in FileStatusCreating; it transitions to
// FileStatusComplete only after a subsequent CmdCommitFile.
func (mfsm *MetadataFSM) handleCmdCreateFile(req CommandCreateFile) error {
	mfsm.crMutex.Lock()
	defer mfsm.crMutex.Unlock()
	mfsm.fiMutex.Lock()
	defer mfsm.fiMutex.Unlock()

	// Reject duplicate file IDs.
	if _, err := mfsm.fileLocked(req.FileID); err == nil {
		return fmt.Errorf("CmdCreateFile: %w: %q", ErrFileExists, req.FileID)
	}

	// File names are unique among non-deleted files.
	if _, taken := mfsm.nameIndex[req.FileName]; taken {
		return fmt.Errorf("CmdCreateFile: %w: %q", ErrNameExists, req.FileName)
	}

	// The chunk list must match the declared geometry. Sizes originate from
	// int64 proto fields, so the conversions below cannot overflow.
	if req.ChunkSize == 0 {
		return fmt.Errorf("CmdCreateFile: %w", ErrInvalidChunkSize)
	}
	expected := chunking.ExpectedChunkCount(int64(req.FileSize), int64(req.ChunkSize))
	if int64(len(req.ChunkIDs)) != expected {
		return fmt.Errorf("CmdCreateFile: %w: file size %d with chunk size %d needs %d chunks, got %d",
			ErrChunkCountMismatch, req.FileSize, req.ChunkSize, expected, len(req.ChunkIDs))
	}

	// Chunk IDs must be unique within the request and against the registry.
	// Assumption: unique fileID ⇒ unique chunkIDs, so registry collisions
	// should practically never happen; we guard against it anyway.
	seen := make(map[string]struct{}, len(req.ChunkIDs))
	for _, cid := range req.ChunkIDs {
		if _, dup := seen[cid]; dup {
			return fmt.Errorf("CmdCreateFile: %w: %q", ErrDuplicateChunkID, cid)
		}
		seen[cid] = struct{}{}
		if _, ok := mfsm.chunkRegistry[cid]; ok {
			return fmt.Errorf("CmdCreateFile: %w: %q", ErrChunkExists, cid)
		}
	}

	// Insert stubs for every chunk belonging to this file.
	for i, cid := range req.ChunkIDs {
		mfsm.chunkRegistry[cid] = &ChunkRecord{
			ChunkID:    cid,
			FileID:     req.FileID,
			ChunkIndex: i,
			Status:     ChunkStatusAllocated,
		}
	}

	mfsm.fileIndex[req.FileID] = &FileRecord{
		FileID:    req.FileID,
		Filename:  req.FileName,
		FileSize:  req.FileSize,
		ChunkSize: req.ChunkSize,
		ChunkIDs:  slices.Clone(req.ChunkIDs),
		Status:    FileStatusCreating,
		CreatedAt: req.CreatedAt,
		UpdatedAt: req.CreatedAt,
	}
	mfsm.nameIndex[req.FileName] = req.FileID

	return nil
}

// handleCmdCommitFile transitions a file from "creating" to "complete".
// Before committing it validates:
//   - File size matches the original declaration.
//   - Every chunk belonging to this file is in ChunkStatusComplete.
//
// The whole-file checksum is stored at commit time — it is NOT known at
// CreateFile time (the file hasn't been uploaded yet), so CommitFile is
// the authoritative source for the file-level checksum.
//
// Commits are idempotent: re-committing a complete file with the same size
// (and the same checksum, when both sides have one) is a no-op, so a client
// may safely retry. Different contents return ErrCommitConflict; a deleted
// file reports ErrFileNotFound. If any validation fails the file status is
// left unchanged and an error is returned.
func (mfsm *MetadataFSM) handleCmdCommitFile(req CommandCommitFile) error {
	mfsm.crMutex.RLock()
	defer mfsm.crMutex.RUnlock()
	mfsm.fiMutex.Lock()
	defer mfsm.fiMutex.Unlock()

	file, err := mfsm.fileLocked(req.FileID)
	if err != nil {
		return errors.Join(errors.New("cmdCommitFile: "), err)
	}

	switch file.Status {
	case FileStatusDeleted:
		return fmt.Errorf("cmdCommitFile: %w: %s is deleted", ErrFileNotFound, req.FileID)
	case FileStatusComplete:
		sameSum := len(file.CheckSum) == 0 || len(req.Checksum) == 0 || bytes.Equal(file.CheckSum, req.Checksum)
		if file.FileSize == req.FileSize && sameSum {
			return nil
		}
		return fmt.Errorf("cmdCommitFile: %w: file %s", ErrCommitConflict, req.FileID)
	}

	if file.FileSize != req.FileSize {
		return fmt.Errorf("cmdCommitFile: %w: declared %d, got %d", ErrFileSizeMismatch, file.FileSize, req.FileSize)
	}

	// Validate that every chunk has been fully replicated and committed.
	for _, cid := range file.ChunkIDs {
		ck, err := mfsm.chunkLocked(cid)
		if err != nil {
			err := errors.New("cmdCommitFile: chunk validation failed : chunk not found")
			mfsm.logger.Error("cmdCommitFile failed", err, "chunk_id", cid)
			return err
		}

		if ck.Status != ChunkStatusComplete {
			err := fmt.Errorf("cmdCommitFile: %w: chunk %s is %s", ErrChunksIncomplete, cid, ck.Status)
			mfsm.logger.Error("cmdCommitFile failed", err, "chunk_id", cid)
			return err
		}
	}

	file.CheckSum = slices.Clone(req.Checksum)
	file.Status = FileStatusComplete
	file.UpdatedAt = req.UpdatedAt
	mfsm.logger.Debug("Commited file", "id", file.FileID)
	return nil
}

// handleCmdDeleteFile deletes a creating or complete file: the file is
// marked deleted and its name freed at once. Each of its chunks that has
// replicas becomes deleting, so its holders are told to delete it on their
// heartbeats (see DeletionsForNode) and it is purged when its last replica
// is evicted. A chunk without replicas is purged right away, and the file
// record goes with its last chunk. Deleting a deleted or unknown file
// returns ErrFileNotFound. With OnlyIfCreating set, a file that is not
// creating is left unchanged and nil is returned.
func (mfsm *MetadataFSM) handleCmdDeleteFile(req CommandDeleteFile) error {
	mfsm.crMutex.Lock()
	defer mfsm.crMutex.Unlock()
	mfsm.fiMutex.Lock()
	defer mfsm.fiMutex.Unlock()

	file, err := mfsm.fileLocked(req.FileID)
	if err != nil {
		return fmt.Errorf("cmdDeleteFile: %w: %s", err, req.FileID)
	}
	if req.OnlyIfCreating && file.Status != FileStatusCreating {
		return nil
	}
	if file.Status == FileStatusDeleted {
		return fmt.Errorf("cmdDeleteFile: %w: %s is already deleted", ErrFileNotFound, req.FileID)
	}

	file.Status = FileStatusDeleted
	file.UpdatedAt = req.UpdatedAt
	// Free the name immediately, but only if this file still owns it.
	if mfsm.nameIndex[file.Filename] == file.FileID {
		delete(mfsm.nameIndex, file.Filename)
	}
	for _, cid := range file.ChunkIDs {
		chunk, ok := mfsm.chunkRegistry[cid]
		if !ok || chunk.FileID != file.FileID {
			continue
		}
		if len(chunk.Replicas) == 0 {
			delete(mfsm.chunkRegistry, cid)
			continue
		}
		chunk.Status = ChunkStatusDeleting
	}
	mfsm.purgeDeletedFileLocked(file.FileID)
	return nil
}

// purgeDeletedFileLocked drops the record of a deleted file once none of
// its chunks remains in the registry. crMutex and fiMutex must be held.
func (mfsm *MetadataFSM) purgeDeletedFileLocked(fileID string) {
	file, ok := mfsm.fileIndex[fileID]
	if !ok || file.Status != FileStatusDeleted {
		return
	}
	for _, cid := range file.ChunkIDs {
		if chunk, ok := mfsm.chunkRegistry[cid]; ok && chunk.FileID == fileID {
			return
		}
	}
	delete(mfsm.fileIndex, fileID)
}

// handleCmdCommitChunk finalises a chunk after replication is confirmed.
// It records the verified checksum, size and replica list, and transitions
// the chunk to ChunkStatusComplete.
//
// Commits are idempotent: re-committing a complete chunk with the same
// checksum (a client retry, or a second replica reporting in) unions the
// new replicas into the existing list. A different checksum is rejected and
// leaves the chunk untouched. Replica entries that resolve to no registered
// node are dropped.
//
// The first commit of an allocated chunk is rejected with ErrTooFewReplicas,
// changing nothing, when fewer than MinReplicas replicas remain once the
// unresolvable entries are dropped.
//
// A commit to a deleting chunk returns ErrFileNotFound, but still unions
// the committers into the replica list so their copies are deleted too.
//
// A successful commit is upload activity: it renews the upload lease of
// the owning file while that file is creating (see ExpiredUploads).
func (mfsm *MetadataFSM) handleCmdCommitChunk(req CommandCommitChunk) error {
	// Lock order matches Snapshot: chunks, files, nodes.
	mfsm.crMutex.Lock()
	defer mfsm.crMutex.Unlock()
	mfsm.fiMutex.Lock()
	defer mfsm.fiMutex.Unlock()
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()

	chunk, err := mfsm.chunkLocked(req.ChunkID)
	if err != nil {
		return errors.Join(errors.New("cmdCommitChunk: "), err)
	}
	if chunk.FileID != req.FileID {
		return fmt.Errorf("cmdCommitChunk: %w: chunk %s belongs to file %q, not %q",
			ErrChunkFileMismatch, req.ChunkID, chunk.FileID, req.FileID)
	}

	replicas := mfsm.normalizeReplicaNodeIDsLocked(req.NodeIDs)

	switch chunk.Status {
	case ChunkStatusAllocated:
		if req.MinReplicas > 0 && len(replicas) < req.MinReplicas {
			return fmt.Errorf("cmdCommitChunk: %w: chunk %s has %d, needs %d",
				ErrTooFewReplicas, req.ChunkID, len(replicas), req.MinReplicas)
		}
		chunk.Status = ChunkStatusComplete
		chunk.Checksum = slices.Clone(req.Checksum)
		chunk.Size = req.Size
		chunk.CommittedAt = req.CommittedAt
		chunk.Replicas = replicas
		mfsm.recordUploadActivityLocked(chunk.FileID, req.CommittedAt)
		return nil
	case ChunkStatusComplete:
		if !bytes.Equal(chunk.Checksum, req.Checksum) {
			return fmt.Errorf("cmdCommitChunk: %w: chunk %s has a different checksum", ErrCommitConflict, req.ChunkID)
		}
		chunk.Replicas = unionReplicas(chunk.Replicas, replicas)
		mfsm.recordUploadActivityLocked(chunk.FileID, req.CommittedAt)
		return nil
	case ChunkStatusDeleting:
		// A late commit (a retry, or a slow replica) after the file was
		// deleted. Record the committers so they are told to delete their
		// copies, then report the file as gone: retrying cannot help.
		chunk.Replicas = unionReplicas(chunk.Replicas, replicas)
		return fmt.Errorf("cmdCommitChunk: %w: chunk %s belongs to a deleted file", ErrFileNotFound, req.ChunkID)
	default:
		return fmt.Errorf("cmdCommitChunk: %w: chunk %s is %s", ErrChunkNotCommittable, req.ChunkID, chunk.Status)
	}
}

// recordUploadActivityLocked moves the UpdatedAt of fileID forward to at
// while the file is creating; it never moves it back. fiMutex must be held.
func (mfsm *MetadataFSM) recordUploadActivityLocked(fileID string, at time.Time) {
	if file, ok := mfsm.fileIndex[fileID]; ok && file.Status == FileStatusCreating && file.UpdatedAt.Before(at) {
		file.UpdatedAt = at
	}
}

// unionReplicas returns a new slice holding existing followed by the
// entries of add it lacks, in first-appearance order (copy-on-write).
func unionReplicas(existing, add []string) []string {
	merged := slices.Clone(existing)
	for _, id := range add {
		if !slices.Contains(merged, id) {
			merged = append(merged, id)
		}
	}
	return merged
}

// normalizeReplicaNodeIDsLocked converts each entry in rawIDs to the ID of a
// registered node that is not dead, preserving first-appearance order and
// removing duplicates. nrMutex must be held (read lock is enough).
// An entry that is a node ID is kept as-is unless that node is dead.
// Otherwise it is treated as an address and resolved by scanning the
// registry in sorted node-ID order (so ties between nodes sharing an
// address resolve identically on every replica), skipping dead nodes.
// Entries that resolve to no such node are dropped.
//
// Dead nodes are dropped because their replicas were already evicted when
// they died; listing one again would never be cleaned up. A dead node that
// returns gets its copies back through its block report.
func (mfsm *MetadataFSM) normalizeReplicaNodeIDsLocked(rawIDs []string) []string {
	normalized := make([]string, 0, len(rawIDs))
	seen := make(map[string]struct{}, len(rawIDs))

	var sortedIDs []string // built lazily, only if an address needs resolving
	add := func(id string) {
		if _, dup := seen[id]; !dup {
			seen[id] = struct{}{}
			normalized = append(normalized, id)
		}
	}

	for _, entry := range rawIDs {
		if node, err := mfsm.nodeLocked(entry); err == nil {
			if node.Status != NodeStatusDead {
				add(entry)
			}
			continue
		}
		if sortedIDs == nil {
			sortedIDs = make([]string, 0, len(mfsm.nodeRegistry))
			for id := range mfsm.nodeRegistry {
				sortedIDs = append(sortedIDs, id)
			}
			sort.Strings(sortedIDs)
		}
		for _, id := range sortedIDs {
			if node := mfsm.nodeRegistry[id]; node.Address == entry && node.Status != NodeStatusDead {
				add(id)
				break
			}
		}
	}

	return normalized
}

// handleCmdEvictChunkFromNode removes a single node from a chunk's
// replica list. This is used during reconciliation (stale replica),
// corruption reporting, node death clean-up and deletion. The replica
// slice is replaced, never edited in place (copy-on-write). Evicting a
// node that holds no replica is a no-op, so repeated evictions are safe.
//
// A set RequireDurableAtLeast is re-checked here, against the node statuses
// at apply time, so a decision taken on an older view can never drop the
// chunk below its replication factor.
//
// A deleting chunk left with no replica is purged from the registry, and
// its file record with it once the file has no chunk left.
func (mfsm *MetadataFSM) handleCmdEvictChunkFromNode(req CommandEvictChunkFromNode) error {
	mfsm.crMutex.Lock()
	defer mfsm.crMutex.Unlock()

	chunk, err := mfsm.chunkLocked(req.ChunkID)
	if err != nil {
		return fmt.Errorf("cmdEvictChunk: %w: %s", err, req.ChunkID)
	}

	idx := slices.Index(chunk.Replicas, req.NodeID)
	if idx == -1 {
		return nil
	}
	if req.RequireDurableAtLeast > 0 {
		if durable := mfsm.durableReplicasExcept(chunk, req.NodeID); durable < req.RequireDurableAtLeast {
			return fmt.Errorf("cmdEvictChunk: %w: chunk %s would keep %d durable replicas without %s, needs %d",
				ErrEvictUnderReplicates, req.ChunkID, durable, req.NodeID, req.RequireDurableAtLeast)
		}
	}
	replicas := make([]string, 0, len(chunk.Replicas)-1)
	replicas = append(replicas, chunk.Replicas[:idx]...)
	replicas = append(replicas, chunk.Replicas[idx+1:]...)
	chunk.Replicas = replicas

	if chunk.Status == ChunkStatusDeleting && len(replicas) == 0 {
		delete(mfsm.chunkRegistry, chunk.ChunkID)
		mfsm.fiMutex.Lock()
		mfsm.purgeDeletedFileLocked(chunk.FileID)
		mfsm.fiMutex.Unlock()
	}
	return nil
}

// durableReplicasExcept counts chunk's replicas, other than nodeID, on
// nodes that may serve (see ReplicaView.Durable). crMutex must be held.
func (mfsm *MetadataFSM) durableReplicasExcept(chunk *ChunkRecord, nodeID string) int {
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()
	durable := 0
	for _, id := range chunk.Replicas {
		if node, ok := mfsm.nodeRegistry[id]; ok && id != nodeID && node.Status.Serves() {
			durable++
		}
	}
	return durable
}

// handleCmdMarkChunkLost marks a chunk as permanently lost.
// This is the terminal state when repair has been exhausted and no
// live replicas remain. A deleting chunk is left alone: it is no longer
// wanted, so it cannot be lost, and it must stay purgeable.
func (mfsm *MetadataFSM) handleCmdMarkChunkLost(req CommandMarkChunkLost) error {
	mfsm.crMutex.Lock()
	defer mfsm.crMutex.Unlock()

	chunk, err := mfsm.chunkLocked(req.ChunkID)
	if err != nil {
		return errors.Join(errors.New("cmdMarkChunkLost: "), err)
	}
	if chunk.Status == ChunkStatusDeleting {
		return nil
	}
	chunk.Status = ChunkStatusLost
	return nil
}

// handleCmdMarkChunkRecovered lists req.NodeID's copy of a lost chunk and
// moves the chunk back to complete: a node reported holding a copy after
// the chunk was given up. Only a lost chunk with a known checksum is
// recovered, and only from a node that is a valid repair source (see
// NodeStatus.IsSource); anything else is left unchanged, so the command is
// idempotent. An unknown chunk or node is an error.
func (mfsm *MetadataFSM) handleCmdMarkChunkRecovered(req CommandMarkChunkRecovered) error {
	mfsm.crMutex.Lock()
	defer mfsm.crMutex.Unlock()
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()

	chunk, err := mfsm.chunkLocked(req.ChunkID)
	if err != nil {
		return fmt.Errorf("cmdMarkChunkRecovered: %w: %s", err, req.ChunkID)
	}
	node, err := mfsm.nodeLocked(req.NodeID)
	if err != nil {
		return fmt.Errorf("cmdMarkChunkRecovered: %w: %s", err, req.NodeID)
	}
	if chunk.Status != ChunkStatusLost || len(chunk.Checksum) == 0 || !node.Status.IsSource() {
		return nil
	}
	chunk.Replicas = unionReplicas(chunk.Replicas, []string{req.NodeID})
	chunk.Status = ChunkStatusComplete
	return nil
}

// Repair-job command handlers

// handleCmdCreateRepairJob creates a new pending repair job in the
// RepairJobRegistry. Duplicate job IDs are rejected.
func (mfsm *MetadataFSM) handleCmdCreateRepairJob(req CommandCreateRepairJob) error {
	mfsm.jrMutex.Lock()
	defer mfsm.jrMutex.Unlock()

	if _, exists := mfsm.repairJobRegistry[req.JobID]; exists {
		return errors.New("cmdCreateRepairJob: job already exists")
	}

	mfsm.repairJobRegistry[req.JobID] = &RepairJob{
		JobID:        req.JobID,
		ChunkID:      req.ChunkID,
		SourceNodeID: req.SourceNode,
		TargetNodeID: req.TargetNode,
		Status:       RepairStatusPending,
		Attempts:     0,
		CreatedAt:    req.CreatedAt,
		UpdatedAt:    req.CreatedAt,
	}
	return nil
}

// handleCmdUpdateRepairJob moves a repair job to a new status. A set
// FromStatus turns the update into a compare-and-set, so two decisions
// about one job (a dispatch racing a timeout, a late result report) cannot
// both apply. The attempt counter is derived from the prior state: it is
// incremented whenever the job becomes failed, unless KeepAttempts is set.
// Likewise the dispatch counter is incremented whenever it becomes
// in-progress.
func (mfsm *MetadataFSM) handleCmdUpdateRepairJob(req CommandUpdateRepairJob) error {
	mfsm.jrMutex.Lock()
	defer mfsm.jrMutex.Unlock()
	job, ok := mfsm.repairJobRegistry[req.JobID]
	if !ok {
		return errors.Join(errors.New("cmdUpdateRepairJob: "), ErrJobNotFound)
	}
	if req.FromStatus != "" && job.Status != req.FromStatus {
		return fmt.Errorf("cmdUpdateRepairJob: %w: job %s is %s, not %s",
			ErrRepairJobConflict, req.JobID, job.Status, req.FromStatus)
	}
	if req.Status == RepairStatusFailed && job.Status != RepairStatusFailed && !req.KeepAttempts {
		job.Attempts++
	}
	if req.Status == RepairStatusInProgress && job.Status != RepairStatusInProgress {
		job.Dispatches++
	}
	job.Status = req.Status
	job.UpdatedAt = req.UpdatedAt
	job.Error = req.Error
	job.NextAttemptAt = req.NextAttemptAt
	job.DispatchedAt = req.DispatchedAt
	if req.SourceNode != "" {
		job.SourceNodeID = req.SourceNode
	}
	if req.TargetNode != "" {
		job.TargetNodeID = req.TargetNode
	}
	return nil
}

// handleCmdPruneRepairJobs deletes terminal (done or abandoned) repair jobs
// last updated before req.Before.
func (mfsm *MetadataFSM) handleCmdPruneRepairJobs(req CommandPruneRepairJobs) error {
	mfsm.jrMutex.Lock()
	defer mfsm.jrMutex.Unlock()
	for id, job := range mfsm.repairJobRegistry {
		terminal := job.Status == RepairStatusDone || job.Status == RepairStatusLost
		if terminal && job.UpdatedAt.Before(req.Before) {
			delete(mfsm.repairJobRegistry, id)
		}
	}
	return nil
}

// handleCmdAddChunkReplica adds a single node to a chunk's replica list.
// This is used after a successful repair to register the new replica.
// A repair that lands on a deleting chunk is recorded too, so the new
// holder is told to delete its copy. The operation is idempotent — if
// the node is already present, it's a no-op. A dead node is never added,
// as in normalizeReplicaNodeIDsLocked.
// The replica slice is replaced, never appended in place (copy-on-write).
func (mfsm *MetadataFSM) handleCmdAddChunkReplica(req CommandAddChunkReplica) error {
	mfsm.crMutex.Lock()
	defer mfsm.crMutex.Unlock()
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()

	chunk, err := mfsm.chunkLocked(req.ChunkID)
	if err != nil {
		return errors.Join(errors.New("cmdAddChunkReplica: "), err)
	}
	if slices.Contains(chunk.Replicas, req.NodeID) {
		return nil // already present, idempotent
	}
	if node, err := mfsm.nodeLocked(req.NodeID); err == nil && node.Status == NodeStatusDead {
		return nil
	}
	replicas := make([]string, 0, len(chunk.Replicas)+1)
	replicas = append(replicas, chunk.Replicas...)
	chunk.Replicas = append(replicas, req.NodeID)
	return nil
}

func (mfsm *MetadataFSM) handleCmdRegisterMetadataNode(req CommandRegisterMetadataNode) error {
	entry := &MetadataNodeEntry{
		NodeID:   req.NodeID,
		RaftAddr: req.RaftAddr,
		GrpcAddr: req.GrpcAddr,
		Zone:     req.Location.Zone,
		Region:   req.Location.Region,
		Geo:      req.Location.Geo,
	}
	return upsert(&mfsm.mnMutex, mfsm.mdNodeRegistry, req.RaftAddr, entry)
}

func (mfsm *MetadataFSM) handleCmdDeregisterMetadataNode(req CommandDeregisterMetadataNode) error {
	mfsm.mnMutex.Lock()
	defer mfsm.mnMutex.Unlock()
	delete(mfsm.mdNodeRegistry, req.RaftAddr)
	return nil
}

// Internal helpers

// upsert inserts or overwrites an entry in the given registry map.
// If mu is non-nil the lock is acquired before the write and released
// on return. Passing mu == nil is allowed for callers that manage
// locking externally.
func upsert[T any](mu sync.Locker, registry map[string]T, key string, entry T) error {
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	if registry == nil {
		return errors.New("upsert: registry is nil")
	}
	registry[key] = entry
	return nil
}

// Read Methods — Public API
//
// These are called by the gRPC handler to serve reads. They do NOT go
// through Raft — they are direct in-memory reads protected by RLocks.

// File reads

// GetFile performs a read-locked lookup of a FileRecord by file ID and
// returns a clone, so callers cannot mutate FSM state.
// Returns ErrFileNotFound if the file is not in the index.
func (mfsm *MetadataFSM) GetFile(fileID string) (*FileRecord, error) {
	mfsm.fiMutex.RLock()
	defer mfsm.fiMutex.RUnlock()
	file, err := mfsm.fileLocked(fileID)
	if err != nil {
		return nil, err
	}
	c := file.Clone()
	return &c, nil
}

// ExpiredUploads returns the sorted IDs of the files still being uploaded
// (status creating) whose last activity was before the given time. An
// upload's activity is its creation and every chunk commit since (see
// handleCmdCommitChunk), so its lease runs from the latest of them.
func (mfsm *MetadataFSM) ExpiredUploads(before time.Time) []string {
	mfsm.fiMutex.RLock()
	defer mfsm.fiMutex.RUnlock()

	var ids []string
	for id, file := range mfsm.fileIndex {
		lastActive := file.CreatedAt
		if file.UpdatedAt.After(lastActive) {
			lastActive = file.UpdatedAt
		}
		if file.Status == FileStatusCreating && lastActive.Before(before) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// GetFileByName returns a clone of the non-deleted file that owns the given
// name, using the name index. Returns ErrFileNotFound if there is none.
func (mfsm *MetadataFSM) GetFileByName(filename string) (*FileRecord, error) {
	mfsm.fiMutex.RLock()
	defer mfsm.fiMutex.RUnlock()
	id, ok := mfsm.nameIndex[filename]
	if !ok {
		return nil, ErrFileNotFound
	}
	file, err := mfsm.fileLocked(id)
	if err != nil {
		return nil, err
	}
	c := file.Clone()
	return &c, nil
}

// ListFilesPage returns one page of non-deleted files, sorted by name, whose
// name starts with prefix, has name > after (an exclusive cursor) and whose
// status equals status. limit <= 0 means no limit. The returned cursor is the
// name of the last file in the page when more files remain, else "".
// Names are unique among non-deleted files, so the name is a stable cursor.
func (mfsm *MetadataFSM) ListFilesPage(prefix, after string, limit int, status FileStatus) ([]*FileRecord, string) {
	mfsm.fiMutex.RLock()
	defer mfsm.fiMutex.RUnlock()

	names := make([]string, 0, len(mfsm.nameIndex))
	for name := range mfsm.nameIndex {
		if name > after && strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	sort.Strings(names)

	page := make([]*FileRecord, 0)
	for _, name := range names {
		file, ok := mfsm.fileIndex[mfsm.nameIndex[name]]
		if !ok || file.Status != status {
			continue
		}
		if limit > 0 && len(page) == limit {
			// At least one more matching file exists beyond this page.
			return page, page[len(page)-1].Filename
		}
		c := file.Clone()
		page = append(page, &c)
	}
	return page, ""
}

// GetFileChunks returns clones of all ChunkRecords belonging to a file,
// ordered by ChunkIndex. Returns ErrFileNotFound if the file does not exist.
func (mfsm *MetadataFSM) GetFileChunks(fileID string) ([]*ChunkRecord, error) {
	// Lock order matches Snapshot: chunk registry before file index.
	mfsm.crMutex.RLock()
	defer mfsm.crMutex.RUnlock()
	mfsm.fiMutex.RLock()
	defer mfsm.fiMutex.RUnlock()

	file, err := mfsm.fileLocked(fileID)
	if err != nil {
		return nil, err
	}

	chunks := make([]*ChunkRecord, 0, len(file.ChunkIDs))
	for _, cid := range file.ChunkIDs {
		ck, err := mfsm.chunkLocked(cid)
		if err != nil {
			return nil, err
		}
		c := ck.Clone()
		chunks = append(chunks, &c)
	}
	return chunks, nil
}

// Chunk reads

// GetChunk performs a read-locked lookup of a ChunkRecord by chunk ID and
// returns a clone, so callers cannot mutate FSM state.
// Returns ErrChunkNotFound if the chunk is not in the registry.
func (mfsm *MetadataFSM) GetChunk(chunkID string) (*ChunkRecord, error) {
	mfsm.crMutex.RLock()
	defer mfsm.crMutex.RUnlock()
	chunk, err := mfsm.chunkLocked(chunkID)
	if err != nil {
		return nil, err
	}
	c := chunk.Clone()
	return &c, nil
}

// ReplicaView classifies a chunk's replicas by the status of the nodes
// holding them. It is the single definition of which replicas may serve
// reads, which may be copied from, and which count toward the
// replication factor. Dead and unregistered nodes appear nowhere.
type ReplicaView struct {
	// Replicas is the chunk's whole replica list, whatever the nodes'
	// status, read together with the classification below.
	Replicas []string
	// Serving holds the replicas on alive or suspect nodes: the ones read
	// paths hand out.
	Serving []NodeEntry
	// Sources holds the replicas on alive, suspect or draining nodes: the
	// valid repair sources. A draining node keeps its data until its
	// chunks are re-replicated, but it is leaving, so it never serves.
	Sources []NodeEntry
	// Durable is the number of Serving replicas, the count toward the
	// replication factor.
	Durable int
	// Alive is the number of Serving replicas on alive (not suspect)
	// nodes: the ones certain to still be there.
	Alive int
}

// Draining returns the Sources that are not Serving: replicas on draining
// nodes, to be evicted once the chunk is at its replication factor
// without them.
func (v ReplicaView) Draining() []NodeEntry {
	var out []NodeEntry
	for _, n := range v.Sources {
		if !slices.ContainsFunc(v.Serving, func(s NodeEntry) bool { return s.NodeID == n.NodeID }) {
			out = append(out, n)
		}
	}
	return out
}

// ReplicaView returns the classified replicas of chunkID, in replica-list
// order. Returns ErrChunkNotFound if the chunk does not exist.
func (mfsm *MetadataFSM) ReplicaView(chunkID string) (ReplicaView, error) {
	mfsm.crMutex.RLock()
	defer mfsm.crMutex.RUnlock()
	chunk, err := mfsm.chunkLocked(chunkID)
	if err != nil {
		return ReplicaView{}, err
	}

	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()

	v := ReplicaView{Replicas: slices.Clone(chunk.Replicas)}
	for _, nodeID := range chunk.Replicas {
		node, ok := mfsm.nodeRegistry[nodeID]
		if !ok {
			continue
		}
		switch {
		case node.Status.Serves():
			v.Serving = append(v.Serving, node.Clone())
			v.Sources = append(v.Sources, node.Clone())
			if node.Status == NodeStatusAlive {
				v.Alive++
			}
		case node.Status.IsSource():
			v.Sources = append(v.Sources, node.Clone())
		}
	}
	v.Durable = len(v.Serving)
	return v, nil
}

// GetChunkLocations returns the replicas of a chunk that may serve reads
// (ReplicaView.Serving). Returns ErrChunkNotFound if the chunk does not
// exist.
func (mfsm *MetadataFSM) GetChunkLocations(chunkID string) ([]NodeEntry, error) {
	v, err := mfsm.ReplicaView(chunkID)
	return v.Serving, err
}

// GetChunksByNode scans the ChunkRegistry and returns the sorted IDs of all
// chunks that have the given node in their replica list.
func (mfsm *MetadataFSM) GetChunksByNode(nodeID string) ([]string, error) {
	return mfsm.filterChunkIDs(func(c *ChunkRecord) bool { return slices.Contains(c.Replicas, nodeID) }), nil
}

// ListChunkIDs returns the sorted IDs of all chunks with the given status.
func (mfsm *MetadataFSM) ListChunkIDs(status ChunkStatus) []string {
	return mfsm.filterChunkIDs(func(c *ChunkRecord) bool { return c.Status == status })
}

// DeletionsForNode returns the sorted IDs of up to limit deleting chunks
// that nodeID still holds: the replicas it should delete. A limit <= 0
// returns none.
func (mfsm *MetadataFSM) DeletionsForNode(nodeID string, limit int) []string {
	if limit <= 0 {
		return nil
	}
	ids := mfsm.filterChunkIDs(func(c *ChunkRecord) bool {
		return c.Status == ChunkStatusDeleting && slices.Contains(c.Replicas, nodeID)
	})
	return ids[:min(len(ids), limit)]
}

// filterChunkIDs returns the sorted IDs of the chunks matching keep.
func (mfsm *MetadataFSM) filterChunkIDs(keep func(*ChunkRecord) bool) []string {
	mfsm.crMutex.RLock()
	defer mfsm.crMutex.RUnlock()

	var chunkIDs []string
	for id, chunk := range mfsm.chunkRegistry {
		if keep(chunk) {
			chunkIDs = append(chunkIDs, id)
		}
	}
	slices.Sort(chunkIDs)
	return chunkIDs
}

// ChunkHealth counts the registered chunks by health; see ChunkHealthCounts.
type ChunkHealth struct {
	Healthy, UnderReplicated, Lost, Allocated, Deleting int64
}

// ChunkHealthCounts classifies every chunk against the replication factor
// rf. Allocated and deleting chunks count in their own buckets. A lost
// chunk, or a complete one with no serving replica (NodeStatus.Serves), is
// Lost; a complete chunk with fewer than rf serving replicas is
// UnderReplicated; any other is Healthy.
func (mfsm *MetadataFSM) ChunkHealthCounts(rf int) ChunkHealth {
	// Lock order matches ReplicaView: chunk registry before node registry.
	mfsm.crMutex.RLock()
	defer mfsm.crMutex.RUnlock()
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()

	var h ChunkHealth
	for _, chunk := range mfsm.chunkRegistry {
		switch chunk.Status {
		case ChunkStatusAllocated:
			h.Allocated++
			continue
		case ChunkStatusDeleting:
			h.Deleting++
			continue
		case ChunkStatusLost:
			h.Lost++
			continue
		}
		serving := 0
		for _, nodeID := range chunk.Replicas {
			if node, ok := mfsm.nodeRegistry[nodeID]; ok && node.Status.Serves() {
				serving++
			}
		}
		switch {
		case chunk.Status == ChunkStatusComplete && serving == 0:
			h.Lost++
		case chunk.Status == ChunkStatusComplete && serving < rf:
			h.UnderReplicated++
		default:
			h.Healthy++
		}
	}
	return h
}

// Node reads

// GetNode performs a read-locked lookup of a NodeEntry by node ID and
// returns a clone, so callers cannot mutate FSM state.
// Returns ErrNodeNotFound if the node is not in the registry.
func (mfsm *MetadataFSM) GetNode(nodeID string) (*NodeEntry, error) {
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()
	node, err := mfsm.nodeLocked(nodeID)
	if err != nil {
		return nil, err
	}
	c := node.Clone()
	return &c, nil
}

// GetLiveNodes returns a copy of every NodeEntry with status "alive".
func (mfsm *MetadataFSM) GetLiveNodes() ([]NodeEntry, error) {
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()

	nodes := make([]NodeEntry, 0)
	for _, node := range mfsm.nodeRegistry {
		if node.Status == NodeStatusAlive {
			nodes = append(nodes, node.Clone())
		}
	}
	return nodes, nil
}

// GetMetadataNodeByRaftAddr looks up the grpc address for a metadata node
// given its raft address. Used by leaderRedirect() to build client-usable
// redirect responses.
func (mfsm *MetadataFSM) GetMetadataNodeByRaftAddr(raftAddr string) (MetadataNodeEntry, error) {
	mfsm.mnMutex.RLock()
	defer mfsm.mnMutex.RUnlock()
	entry, ok := mfsm.mdNodeRegistry[raftAddr]
	if !ok {
		return MetadataNodeEntry{}, ErrMetadataNodeNotFound
	}
	return *entry, nil
}

// Repair reads

// GetRepairJob performs a read-locked lookup of a RepairJob by job ID.
// Returns a value copy so callers cannot mutate FSM state directly.
// Returns ErrJobNotFound if the job is not in the registry.
func (mfsm *MetadataFSM) GetRepairJob(jobID string) (RepairJob, error) {
	mfsm.jrMutex.RLock()
	defer mfsm.jrMutex.RUnlock()
	job, ok := mfsm.repairJobRegistry[jobID]
	if !ok {
		return RepairJob{}, ErrJobNotFound
	}
	return *job, nil
}

// GetJobsByStatus returns value copies of all repair jobs with the given
// status, oldest first (see filterJobs).
func (mfsm *MetadataFSM) GetJobsByStatus(status RepairStatus) ([]RepairJob, error) {
	return mfsm.filterJobs(func(j *RepairJob) bool { return j.Status == status }), nil
}

// GetPendingJobsForNode returns value copies of all pending repair jobs
// whose source is the given node, oldest first. The scheduler dispatches
// them on the node's heartbeat.
func (mfsm *MetadataFSM) GetPendingJobsForNode(nodeID string) ([]RepairJob, error) {
	return mfsm.filterJobs(func(j *RepairJob) bool {
		return j.Status == RepairStatusPending && j.SourceNodeID == nodeID
	}), nil
}

// ActiveRepairJobs returns value copies of the chunk's active (pending or
// in-progress) repair jobs, oldest first.
func (mfsm *MetadataFSM) ActiveRepairJobs(chunkID string) []RepairJob {
	return mfsm.filterJobs(func(j *RepairJob) bool { return j.ChunkID == chunkID && j.IsActive() })
}

// ActiveRepairCount returns the number of the chunk's pending or
// in-progress repair jobs.
func (mfsm *MetadataFSM) ActiveRepairCount(chunkID string) int {
	return len(mfsm.ActiveRepairJobs(chunkID))
}

// filterJobs returns value copies of the repair jobs matching keep, ordered
// by CreatedAt then JobID so callers see a stable order.
func (mfsm *MetadataFSM) filterJobs(keep func(*RepairJob) bool) []RepairJob {
	mfsm.jrMutex.RLock()
	defer mfsm.jrMutex.RUnlock()

	var jobs []RepairJob
	for _, job := range mfsm.repairJobRegistry {
		if keep(job) {
			jobs = append(jobs, *job)
		}
	}
	slices.SortFunc(jobs, func(a, b RepairJob) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(a.JobID, b.JobID)
	})
	return jobs
}

// GetAllNodes returns a value-copy of every NodeEntry in the registry,
// regardless of status. Used by NodeWatcher.Sweep() to iterate all nodes
// without holding the lock for the entire sweep duration.
func (mfsm *MetadataFSM) GetAllNodes() []NodeEntry {
	mfsm.nrMutex.RLock()
	defer mfsm.nrMutex.RUnlock()

	nodes := make([]NodeEntry, 0, len(mfsm.nodeRegistry))
	for _, node := range mfsm.nodeRegistry {
		nodes = append(nodes, node.Clone())
	}
	return nodes
}

func ProposeUpdateNodeSpace(raft *raft.Raft, nodeID string, space uint64, cc uint64) error {
	us := CommandUpdateNodeSpace{
		NodeID:     nodeID,
		FreeSpace:  space,
		ChunkCount: cc,
		UpdatedAt:  time.Now(),
	}
	payload, err := json.Marshal(us)
	if err != nil {
		return err
	}
	cmd := MetadataCommand{
		Type:    CmdUpdateNodeSpace,
		Payload: payload,
	}
	return Propose(raft, cmd)
}
