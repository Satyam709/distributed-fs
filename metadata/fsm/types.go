package fsm

import (
	"slices"
	"time"

	"github.com/satyam709/distributed-fs/internal/topology"
)

// FileStatus represents the lifecycle state of a file.
type FileStatus string

const (
	FileStatusCreating FileStatus = "creating"
	FileStatusComplete FileStatus = "complete"
	FileStatusDeleted  FileStatus = "deleted"
)

// ChunkStatus represents the lifecycle state of a chunk.
type ChunkStatus string

const (
	ChunkStatusAllocated ChunkStatus = "allocated"
	ChunkStatusComplete  ChunkStatus = "complete"
	ChunkStatusLost      ChunkStatus = "lost"
	// ChunkStatusDeleting: the owning file was deleted and the chunk's
	// replicas are being removed from their storage nodes. The chunk is
	// dropped from the registry once its last replica is evicted.
	ChunkStatusDeleting ChunkStatus = "deleting"
)

// NodeStatus represents the health state of a storage node.
type NodeStatus string

const (
	NodeStatusAlive    NodeStatus = "alive"
	NodeStatusSuspect  NodeStatus = "suspect"
	NodeStatusDead     NodeStatus = "dead"
	NodeStatusDraining NodeStatus = "draining"
)

// Serves reports whether replicas on a node in this status may serve reads
// and count toward the replication factor: alive and suspect nodes.
func (s NodeStatus) Serves() bool {
	return s == NodeStatusAlive || s == NodeStatusSuspect
}

// IsSource reports whether replicas on a node in this status may be copied
// from: serving nodes, and draining nodes, which keep their data until it is
// re-replicated.
func (s NodeStatus) IsSource() bool {
	return s.Serves() || s == NodeStatusDraining
}

// RepairStatus represents the lifecycle state of a repair job.
type RepairStatus string

const (
	RepairStatusPending    RepairStatus = "pending"
	RepairStatusInProgress RepairStatus = "in-progress"
	RepairStatusDone       RepairStatus = "done"
	RepairStatusFailed     RepairStatus = "failed"
	// RepairStatusLost is terminal: the job was given up after exhausting
	// its attempts or losing every source replica.
	RepairStatusLost RepairStatus = "abandoned"
)

// FileRecord represents a file tracked by the metadata service.
// ChunkIDs is ordered — the slice index equals the chunk_index.
type FileRecord struct {
	FileID    string     `json:"file_id"`
	Filename  string     `json:"filename"`
	FileSize  uint64     `json:"file_size"`
	ChunkSize uint64     `json:"chunk_size"`
	CheckSum  []byte     `json:"checksum"`
	ChunkIDs  []string   `json:"chunk_ids"`
	Status    FileStatus `json:"status"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
}

// ChunkRecord represents a single chunk and the set of storage nodes
// that hold replicas of it.
type ChunkRecord struct {
	ChunkID    string      `json:"chunk_id"`
	FileID     string      `json:"file_id"`
	ChunkIndex int         `json:"chunk_index"`
	Size       int64       `json:"size"`
	Checksum   []byte      `json:"checksum"`
	Replicas   []string    `json:"replicas"` // node IDs holding this chunk
	Status     ChunkStatus `json:"status"`
	Version    int64       `json:"version"`
	// CommittedAt is set by the first successful commit and never moved.
	CommittedAt time.Time `json:"committed_at"`
}

// NodeEntry represents a storage node as known by the metadata service.
// Liveness timestamps are deliberately not stored here: they are
// leader-local and live in the NodeWatcher.
type NodeEntry struct {
	NodeID       string     `json:"node_id"`
	Address      string     `json:"address"`
	Status       NodeStatus `json:"status"`
	FreeSpace    uint64     `json:"free_space"`
	ChunkCount   uint64     `json:"chunk_count"`
	RegisteredAt time.Time  `json:"registered_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	// Zone, Region and Geo are where the node runs, as it last registered.
	// A nil Geo means the node is unplaced.
	Zone   string        `json:"zone"`
	Region string        `json:"region"`
	Geo    *topology.Geo `json:"geo"`
}

// RepairJob represents one unit of chunk-repair work: copy ChunkID from
// SourceNodeID to TargetNodeID.
type RepairJob struct {
	JobID        string       `json:"job_id"`
	ChunkID      string       `json:"chunk_id"`
	Error        string       `json:"error"`
	SourceNodeID string       `json:"source_node_id"`
	TargetNodeID string       `json:"target_node_id"`
	Status       RepairStatus `json:"status"`
	// Attempts counts failures; the FSM increments it whenever the job
	// becomes failed.
	Attempts  uint64    `json:"attempts"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
	// NextAttemptAt is when a failed job may be retried.
	NextAttemptAt time.Time `json:"next_attempt_at"`
	// DispatchedAt is when the job was last handed to its source node.
	DispatchedAt time.Time `json:"dispatched_at"`
	// Dispatches counts how often the job was handed to its source node;
	// the FSM increments it whenever the job becomes in-progress. Its
	// current value identifies the current dispatch: a result report must
	// echo it to be credited.
	Dispatches uint64 `json:"dispatches"`
}

// IsActive reports whether the job is pending or in progress, i.e. still
// expected to produce a replica without further scheduling.
func (j RepairJob) IsActive() bool {
	return j.Status == RepairStatusPending || j.Status == RepairStatusInProgress
}

// MetadataNodeEntry stores the raft→grpc address mapping for a metadata
// cluster member. Used by the leader redirect mechanism to tell clients
// which gRPC address to reconnect to.
type MetadataNodeEntry struct {
	NodeID   string `json:"node_id"`
	RaftAddr string `json:"raft_addr"`
	GrpcAddr string `json:"grpc_addr"`
	// Zone, Region and Geo are where the node runs, as it last registered.
	Zone   string        `json:"zone"`
	Region string        `json:"region"`
	Geo    *topology.Geo `json:"geo"`
}

// Clone returns a deep copy of the record; the ChunkIDs and CheckSum
// slices are not shared with the original.
func (f FileRecord) Clone() FileRecord {
	f.ChunkIDs = slices.Clone(f.ChunkIDs)
	f.CheckSum = slices.Clone(f.CheckSum)
	return f
}

// Clone returns a deep copy of the record; the Replicas and Checksum
// slices are not shared with the original.
func (c ChunkRecord) Clone() ChunkRecord {
	c.Replicas = slices.Clone(c.Replicas)
	c.Checksum = slices.Clone(c.Checksum)
	return c
}

// Clone returns a deep copy of the entry; the Geo is not shared with the
// original.
func (n NodeEntry) Clone() NodeEntry {
	if n.Geo != nil {
		g := *n.Geo
		n.Geo = &g
	}
	return n
}
