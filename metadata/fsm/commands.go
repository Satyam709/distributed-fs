package fsm

import (
	"encoding/json"
	"time"

	"github.com/hashicorp/raft"
	"github.com/satyam709/distributed-fs/internal/topology"
)

// MetadataCmdType identifies the kind of mutation being applied to the FSM.
// Every value maps 1:1 to a concrete Command* struct and a handler in
// MetadataFSM.Apply(). Values are persisted in the Raft log, so they are
// explicit: never renumber or reuse one, only append new ones.
type MetadataCmdType int

const (
	// Node commands

	// CmdRegisterNode — triggered by storage-node startup.
	// Adds or re-activates a NodeEntry in the NodeRegistry.
	CmdRegisterNode MetadataCmdType = 0

	// CmdDeregisterNode — triggered by graceful storage-node shutdown.
	// Marks the node as "draining".
	CmdDeregisterNode MetadataCmdType = 1

	// CmdMarkNodeDead — triggered by NodeWatcher heartbeat timeout.
	// Marks the node as "dead" and removes it from placement eligibility.
	CmdMarkNodeDead MetadataCmdType = 2

	// CmdMarkNodeAlive — triggered by node re-registration.
	// Transitions the node back to "alive".
	CmdMarkNodeAlive MetadataCmdType = 3

	// CmdUpdateNodeSpace — triggered periodically from heartbeat data.
	// Updates FreeSpace and ChunkCount on the NodeEntry.
	CmdUpdateNodeSpace MetadataCmdType = 4

	// File commands

	// CmdCreateFile — triggered by client upload start.
	// Adds a FileRecord (status: creating) and stub ChunkRecords.
	CmdCreateFile MetadataCmdType = 5

	// CmdCommitFile — triggered by client after all chunks are done.
	// Marks the FileRecord as complete after validating every chunk.
	CmdCommitFile MetadataCmdType = 6

	// CmdDeleteFile — triggered by a client delete request, or by the
	// garbage collector for an upload whose lease expired.
	// Marks the FileRecord as deleted and its chunks as deleting; storage
	// nodes are told to delete the replicas on their heartbeats.
	CmdDeleteFile MetadataCmdType = 7

	// CmdCommitChunk — triggered by storage node after replication.
	// Records the confirmed replica list and checksum, marks complete.
	CmdCommitChunk MetadataCmdType = 8

	// CmdEvictChunkFromNode — triggered by reconciliation or node death.
	// Removes a node from the chunk's replica list; a deleting chunk left
	// with no replica is purged, and so is its file once no chunk remains.
	CmdEvictChunkFromNode MetadataCmdType = 9

	// CmdMarkChunkLost — triggered when repair is exhausted.
	// Marks the chunk as permanently lost (no live replicas).
	CmdMarkChunkLost MetadataCmdType = 10

	// Repair-job commands

	// CmdCreateRepairJob — triggered by RepairScheduler.
	// Adds a new RepairJob to the RepairJobRegistry.
	CmdCreateRepairJob MetadataCmdType = 11

	// CmdUpdateRepairJob — triggered by RepairScheduler (dispatch, result
	// report, timeout, retry, abandon). Moves a RepairJob to a new status;
	// becoming failed increments its attempt count.
	CmdUpdateRepairJob MetadataCmdType = 12

	// CmdAddChunkReplica — triggered by RepairScheduler after successful repair.
	// Adds a single node to a chunk's replica list.
	CmdAddChunkReplica MetadataCmdType = 13

	// Metadata node commands

	// CmdRegisterMetadataNode — registers or updates metadata node raft→grpc mapping.
	CmdRegisterMetadataNode MetadataCmdType = 14

	// CmdDeregisterMetadataNode — removes a metadata node from the address registry.
	CmdDeregisterMetadataNode MetadataCmdType = 15

	// CmdMarkNodeSuspect — triggered by NodeWatcher when a node misses
	// heartbeats for SuspectTimeout. Only transitions alive → suspect.
	CmdMarkNodeSuspect MetadataCmdType = 16

	// CmdPruneRepairJobs — triggered by RepairScheduler housekeeping.
	// Deletes done and abandoned repair jobs last updated before a cutoff.
	CmdPruneRepairJobs MetadataCmdType = 17

	// CmdMarkChunkRecovered — triggered by the reconciler when a node
	// reports holding a lost chunk. Lists the node's copy and moves the
	// chunk back to complete.
	CmdMarkChunkRecovered MetadataCmdType = 18
)

// MetadataCommand is the generic envelope serialised into every Raft log
// entry. Type selects the handler; Payload carries the command-specific
// struct encoded as JSON.
type MetadataCommand struct {
	Type    MetadataCmdType `json:"type"`
	Payload []byte          `json:"payload"`
}

// CommandRegisterNode carries the data needed to register a new storage
// node or re-activate an existing one.
type CommandRegisterNode struct {
	NodeID     string    `json:"node_id"`
	Address    string    `json:"address"`
	FreeSpace  uint64    `json:"freespace"`
	ChunkCount uint64    `json:"chunkcount"`
	CreatedAt  time.Time `json:"created_at"`
	// Location is stored verbatim; a re-register overwrites it.
	Location topology.Location `json:"location"`
}

// CommandDeregisterNode marks a node as draining (graceful shutdown).
type CommandDeregisterNode struct {
	NodeID    string    `json:"node_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CommandMarkNodeDead transitions a node to "dead" after heartbeat timeout.
type CommandMarkNodeDead struct {
	NodeID    string    `json:"node_id"`
	UpdatedAt time.Time `json:"updated_at"`
	// ExpectStatus, when set, makes the command conditional: a node no
	// longer in this status (e.g. revived since the decision) is left
	// untouched and the command succeeds as a no-op.
	ExpectStatus NodeStatus `json:"expect_status,omitempty"`
}

// CommandMarkNodeSuspect transitions an alive node to "suspect" after it
// has missed heartbeats for SuspectTimeout. Nodes in any other state are
// left untouched.
type CommandMarkNodeSuspect struct {
	NodeID    string    `json:"node_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CommandMarkNodeAlive transitions a node back to "alive" after re-registration.
type CommandMarkNodeAlive struct {
	NodeID    string    `json:"node_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CommandUpdateNodeSpace updates free-space and chunk-count metrics for
// a storage node. Proposed periodically from heartbeat data.
type CommandUpdateNodeSpace struct {
	NodeID     string    `json:"node_id"`
	FreeSpace  uint64    `json:"freespace"`
	ChunkCount uint64    `json:"chunkcount"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// File commands

// CommandCreateFile records a new file and its ordered chunk ID list.
type CommandCreateFile struct {
	FileID    string    `json:"file_id"`
	FileName  string    `json:"filename"`
	ChunkIDs  []string  `json:"chunk_ids"`
	FileSize  uint64    `json:"filesize"`
	ChunkSize uint64    `json:"chunk_size"`
	Checksum  []byte    `json:"checksum"`
	CreatedAt time.Time `json:"created_at"`
}

// CommandCommitFile transitions a file from "creating" to "complete"
// after validating size, checksum, and chunk statuses.
type CommandCommitFile struct {
	FileID    string    `json:"file_id"`
	FileSize  uint64    `json:"filesize"`
	Checksum  []byte    `json:"checksum"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CommandDeleteFile marks a creating or complete file as deleted. Chunks
// with replicas become deleting; the rest are dropped at once.
type CommandDeleteFile struct {
	FileID    string    `json:"file_id"`
	UpdatedAt time.Time `json:"updated_at"`
	// OnlyIfCreating makes the delete conditional: a file that is no longer
	// being uploaded (complete, or already deleted) is left untouched and
	// the command succeeds as a no-op. The garbage collector sets it, so an
	// upload committed after it was judged abandoned is never deleted.
	OnlyIfCreating bool `json:"only_if_creating,omitempty"`
}

// CommandCommitChunk finalises a chunk with the confirmed replica list
// and checksum after replication completes on the storage nodes.
type CommandCommitChunk struct {
	ChunkID     string    `json:"chunk_id"`
	FileID      string    `json:"file_id"`  // must match the chunk's owning file
	NodeIDs     []string  `json:"node_ids"` // storage nodes (IDs or addresses) that confirmed holding the chunk
	Checksum    []byte    `json:"checksum"`
	Size        int64     `json:"size"` // bytes written
	CommittedAt time.Time `json:"committed_at"`
	// MinReplicas, when positive, is the write quorum: the first commit of
	// an allocated chunk needs at least this many replicas that resolve to
	// live registered nodes. Re-commits of a complete chunk ignore it.
	MinReplicas int `json:"min_replicas,omitempty"`
}

// CommandEvictChunkFromNode removes a node from a chunk's replica list.
// Used during reconciliation, corruption reporting, node death, or once a
// draining node's copy is no longer needed.
type CommandEvictChunkFromNode struct {
	ChunkID   string    `json:"chunk_id"`
	NodeID    string    `json:"node_id"`
	EvictedAt time.Time `json:"evicted_at"`
	Reason    string    `json:"reason"` // human-readable eviction reason for audit
	// RequireDurableAtLeast, when positive, makes the eviction conditional:
	// it is rejected with ErrEvictUnderReplicates unless at least this many
	// of the chunk's other replicas are on alive or suspect nodes.
	RequireDurableAtLeast int `json:"require_durable_at_least,omitempty"`
}

// CommandMarkChunkLost marks a chunk as permanently lost when repair
// is exhausted and no live replicas remain.
type CommandMarkChunkLost struct {
	ChunkID string `json:"chunk_id"`
}

// CommandMarkChunkRecovered lists NodeID's copy of a lost chunk and moves
// the chunk back to complete, in one step.
type CommandMarkChunkRecovered struct {
	ChunkID string `json:"chunk_id"`
	NodeID  string `json:"node_id"`
}

// Repair-job commands

// CommandCreateRepairJob creates a new pending repair job copying ChunkID
// from SourceNode to TargetNode.
type CommandCreateRepairJob struct {
	JobID      string    `json:"job_id"`
	CreatedAt  time.Time `json:"created_at"`
	ChunkID    string    `json:"chunk_id"`
	SourceNode string    `json:"source_node"`
	TargetNode string    `json:"target_node"`
}

// CommandUpdateRepairJob moves an existing repair job to Status. The
// attempt and dispatch counters are owned by the FSM: they are incremented
// whenever the job becomes failed and in-progress respectively. NextAttemptAt, DispatchedAt and Error replace the job's
// values; SourceNode and TargetNode replace them only when non-empty.
type CommandUpdateRepairJob struct {
	JobID string `json:"job_id"`
	// FromStatus, when set, makes the update conditional: it is rejected
	// with ErrRepairJobConflict unless the job is currently in FromStatus.
	FromStatus    RepairStatus `json:"from_status"`
	Status        RepairStatus `json:"status"`
	SourceNode    string       `json:"source_node"`
	TargetNode    string       `json:"target_node"`
	NextAttemptAt time.Time    `json:"next_attempt_at"`
	DispatchedAt  time.Time    `json:"dispatched_at"`
	UpdatedAt     time.Time    `json:"updated_at"`
	Error         string       `json:"error"` // empty on success
	// KeepAttempts makes a move to failed not count as an attempt: the job
	// was delayed (e.g. it waited too long for dispatch), not failed.
	KeepAttempts bool `json:"keep_attempts"`
}

// CommandPruneRepairJobs deletes done and abandoned repair jobs whose
// UpdatedAt is before Before.
type CommandPruneRepairJobs struct {
	Before time.Time `json:"before"`
}

// CommandAddChunkReplica adds a single node to a chunk's replica list.
// Used by the RepairScheduler after a successful repair operation.
type CommandAddChunkReplica struct {
	ChunkID string `json:"chunk_id"`
	NodeID  string `json:"node_id"`
}

// CommandRegisterMetadataNode stores or updates the raft→grpc address
// mapping for a metadata cluster member.
type CommandRegisterMetadataNode struct {
	NodeID   string `json:"node_id"`
	RaftAddr string `json:"raft_addr"`
	GrpcAddr string `json:"grpc_addr"`
	// Location is stored verbatim; a re-register overwrites it.
	Location topology.Location `json:"location"`
}

// CommandDeregisterMetadataNode removes a metadata node from the address
// registry, typically during graceful shutdown.
type CommandDeregisterMetadataNode struct {
	NodeID   string `json:"node_id"`
	RaftAddr string `json:"raft_addr"` // key used in mdNodeRegistry
}

// Propose serialises the given MetadataCommand and submits it to the
// Raft cluster via raft.Apply. It blocks until the entry is committed
// by a majority of nodes (or the 5-second timeout expires).
//
// This is the single chokepoint for all state-mutating operations.
// Only the Raft leader may call Propose; followers must reject writes
// and redirect clients to the current leader.
//
// The function checks both the Raft-level error (transport/timeout) and
// the FSM Apply() return value. If the FSM handler returns an error it
// is surfaced to the caller — otherwise mutations could be silently
// rejected while the gRPC handler reports success.
func Propose(raft *raft.Raft, cmd MetadataCommand) error {
	data, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	f := raft.Apply(data, 5*time.Second)
	if err := f.Error(); err != nil {
		return err
	}
	// f.Response() returns the value from FSM.Apply(). By convention
	// our handlers return nil on success or an error on failure.
	if resp := f.Response(); resp != nil {
		if fsmErr, ok := resp.(error); ok {
			return fsmErr
		}
	}
	return nil
}
