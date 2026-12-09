// config.go
package metadata

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/internal/topology"
)

const (
	DefaultNodeID   = "node-1"
	DefaultGRPCAddr = ":4001"
	DefaultRaftAddr = "127.0.0.1:5001"
	DefaultRaftDir  = "./data/metadata/raft"

	DefaultReplicationFactor = 3
	// DefaultMinWriteReplicas is the write quorum W: the fewest confirmed
	// replicas a chunk commit needs.
	DefaultMinWriteReplicas = 2
	DefaultSuspectTimeout   = 10 * time.Second
	DefaultDeadTimeout      = 30 * time.Second
	DefaultWatcherInterval  = 5 * time.Second

	DefaultRepairTickInterval   = 5 * time.Second
	DefaultRepairJobTimeout     = 2 * time.Minute
	DefaultMaxRepairAttempts    = 8
	DefaultRepairRescanInterval = 60 * time.Second
	DefaultDoneJobRetention     = time.Hour

	DefaultUploadLeaseTTL   = time.Hour
	DefaultGCInterval       = 30 * time.Second
	DefaultDeleteBatchLimit = 1000

	DefaultHeartbeatTimeout = 1 * time.Second
	DefaultElectionTimeout  = 5 * time.Second
	DefaultSnapshotInterval = 30 * time.Second

	DefaultSnapshotThreshold = 8192
	DefaultSnapshotRetain    = 2
)

const (
	EnvMetadataNodeID            string = "METADATA_NODE_ID"
	EnvMetadataGrpcAddr          string = "METADATA_GRPC_ADDR"
	EnvMetadataGRPCAdvertise     string = "METADATA_GRPC_ADVERTISE"
	EnvMetadataRaftAddr          string = "METADATA_RAFT_ADDR"
	EnvMetadataRaftAdvertise     string = "METADATA_RAFT_ADVERTISE"
	EnvMetadataRaftDir           string = "METADATA_RAFT_DIR"
	EnvMetadataPeerAddrs         string = "METADATA_PEER_ADDRS"
	EnvMetadataBootstrap         string = "METADATA_BOOTSTRAP"
	EnvMetadataReplicationFactor string = "METADATA_REPLICATION_FACTOR"
	EnvMetadataMinWriteReplicas  string = "METADATA_MIN_WRITE_REPLICAS"
	EnvMetadataJsonConfigPath    string = "METADATA_CONFIG"

	EnvMetadataSuspectTimeout    string = "METADATA_SUSPECT_TIMEOUT"
	EnvMetadataDeadTimeout       string = "METADATA_DEAD_TIMEOUT"
	EnvMetadataWatcherInterval   string = "METADATA_WATCHER_INTERVAL"
	EnvMetadataHeartbeatTimeout  string = "METADATA_HEARTBEAT_TIMEOUT"
	EnvMetadataElectionTimeout   string = "METADATA_ELECTION_TIMEOUT"
	EnvMetadataSnapshotInterval  string = "METADATA_SNAPSHOT_INTERVAL"
	EnvMetadataSnapshotThreshold string = "METADATA_SNAPSHOT_THRESHOLD"
	EnvMetadataSnapshotRetain    string = "METADATA_SNAPSHOT_RETAIN"

	EnvMetadataRepairTickInterval   string = "METADATA_REPAIR_TICK_INTERVAL"
	EnvMetadataRepairJobTimeout     string = "METADATA_REPAIR_JOB_TIMEOUT"
	EnvMetadataMaxRepairAttempts    string = "METADATA_MAX_REPAIR_ATTEMPTS"
	EnvMetadataRepairRescanInterval string = "METADATA_REPAIR_RESCAN_INTERVAL"
	EnvMetadataDoneJobRetention     string = "METADATA_DONE_JOB_RETENTION"

	EnvMetadataUploadLeaseTTL   string = "METADATA_UPLOAD_LEASE_TTL"
	EnvMetadataGCInterval       string = "METADATA_GC_INTERVAL"
	EnvMetadataDeleteBatchLimit string = "METADATA_DELETE_BATCH_LIMIT"
)

type NodeConfig struct {
	NodeID        string            `json:"node_id"`
	GRPCAddr      string            `json:"grpc_addr"`
	GRPCAdvertise string            `json:"grpc_advertise"`
	RaftAddr      string            `json:"raft_addr"`
	RaftAdvertise string            `json:"raft_advertise"`
	RaftDir       string            `json:"raft_dir"`
	PeerAddrs     map[string]string `json:"peer_addrs"` // nodeID → raftAddr

	Bootstrap bool `json:"bootstrap"`

	ReplicationFactor int `json:"replication_factor"`
	// MinWriteReplicas is the write quorum W: a chunk commit needs at least
	// this many confirmed replicas, and an upload starts only if at least
	// this many nodes can be placed. 1 <= W <= ReplicationFactor.
	MinWriteReplicas int           `json:"min_write_replicas"`
	SuspectTimeout   time.Duration `json:"suspect_timeout"`
	DeadTimeout      time.Duration `json:"dead_timeout"`
	WatcherInterval  time.Duration `json:"watcher_interval"`

	HeartbeatTimeout time.Duration `json:"heartbeat_timeout"`
	ElectionTimeout  time.Duration `json:"election_timeout"`
	SnapshotInterval time.Duration `json:"snapshot_interval"`

	SnapshotThreshold uint64 `json:"snapshot_threshold"`
	SnapshotRetain    int    `json:"snapshot_retain"`

	// Repair scheduler: tick period, how long a dispatched job may stay
	// silent, failures before a job is abandoned, full-rescan period, and
	// how long done/abandoned jobs are kept.
	RepairTickInterval   time.Duration `json:"repair_tick_interval"`
	RepairJobTimeout     time.Duration `json:"repair_job_timeout"`
	MaxRepairAttempts    int           `json:"max_repair_attempts"`
	RepairRescanInterval time.Duration `json:"repair_rescan_interval"`
	DoneJobRetention     time.Duration `json:"done_job_retention"`

	// Garbage collection: how long an unfinished upload may stay idle (no
	// chunk committed) before it is deleted, the collector period, and the most chunk deletions one
	// heartbeat response carries.
	UploadLeaseTTL   time.Duration `json:"upload_lease_ttl"`
	GCInterval       time.Duration `json:"gc_interval"`
	DeleteBatchLimit int           `json:"delete_batch_limit"`

	// Location is where this node runs, from DFS_ZONE, DFS_REGION and
	// DFS_GEO (JSON keys zone, region and geo). Every field is optional.
	Location topology.Location `json:"-"`
}

func DefaultNodeConfig() NodeConfig {
	return NodeConfig{
		NodeID:            DefaultNodeID,
		GRPCAddr:          DefaultGRPCAddr,
		RaftAddr:          DefaultRaftAddr,
		RaftDir:           DefaultRaftDir,
		ReplicationFactor: DefaultReplicationFactor,
		MinWriteReplicas:  DefaultMinWriteReplicas,
		SuspectTimeout:    DefaultSuspectTimeout,
		DeadTimeout:       DefaultDeadTimeout,
		WatcherInterval:   DefaultWatcherInterval,
		HeartbeatTimeout:  DefaultHeartbeatTimeout,
		ElectionTimeout:   DefaultElectionTimeout,
		SnapshotInterval:  DefaultSnapshotInterval,
		SnapshotThreshold: DefaultSnapshotThreshold,
		SnapshotRetain:    DefaultSnapshotRetain,

		RepairTickInterval:   DefaultRepairTickInterval,
		RepairJobTimeout:     DefaultRepairJobTimeout,
		MaxRepairAttempts:    DefaultMaxRepairAttempts,
		RepairRescanInterval: DefaultRepairRescanInterval,
		DoneJobRetention:     DefaultDoneJobRetention,

		UploadLeaseTTL:   DefaultUploadLeaseTTL,
		GCInterval:       DefaultGCInterval,
		DeleteBatchLimit: DefaultDeleteBatchLimit,
	}
}

func (c *NodeConfig) Validate() error {
	if c.NodeID == "" {
		return errors.New("config: NodeID is required")
	}
	if c.GRPCAddr == "" {
		return errors.New("config: GRPCAddr is required")
	}
	if c.RaftAddr == "" {
		return errors.New("config: RaftAddr is required")
	}
	if c.RaftDir == "" {
		return errors.New("config: RaftDir is required")
	}
	// Each chunk is written through one chain of RF nodes, and the
	// WriteChunk protocol caps a chain at pipeline.MaxChainLength.
	if rf := c.ReplicationCount(); rf > pipeline.MaxChainLength {
		return fmt.Errorf("config: ReplicationFactor %d exceeds the maximum write chain length %d",
			rf, pipeline.MaxChainLength)
	}
	if rf := c.ReplicationCount(); c.MinWriteReplicas < 1 || c.MinWriteReplicas > rf {
		return fmt.Errorf("config: require 1 <= MinWriteReplicas <= ReplicationFactor (%d), got %d",
			rf, c.MinWriteReplicas)
	}
	if c.SuspectTimeout <= 0 || c.DeadTimeout <= 0 || c.WatcherInterval <= 0 {
		return errors.New("config: SuspectTimeout, DeadTimeout and WatcherInterval must be positive")
	}
	if c.WatcherInterval >= c.SuspectTimeout || c.SuspectTimeout >= c.DeadTimeout {
		return fmt.Errorf("config: require WatcherInterval (%s) < SuspectTimeout (%s) < DeadTimeout (%s)",
			c.WatcherInterval, c.SuspectTimeout, c.DeadTimeout)
	}
	for _, f := range []struct {
		name string
		d    time.Duration
	}{
		{"RepairTickInterval", c.RepairTickInterval},
		{"RepairJobTimeout", c.RepairJobTimeout},
		{"RepairRescanInterval", c.RepairRescanInterval},
		{"DoneJobRetention", c.DoneJobRetention},
		{"UploadLeaseTTL", c.UploadLeaseTTL},
		{"GCInterval", c.GCInterval},
	} {
		if f.d <= 0 {
			return fmt.Errorf("config: %s must be positive, got %s", f.name, f.d)
		}
	}
	if c.MaxRepairAttempts <= 0 {
		return fmt.Errorf("config: MaxRepairAttempts must be positive, got %d", c.MaxRepairAttempts)
	}
	if c.DeleteBatchLimit <= 0 {
		return fmt.Errorf("config: DeleteBatchLimit must be positive, got %d", c.DeleteBatchLimit)
	}
	if err := os.MkdirAll(c.RaftDir, 0755); err != nil {
		return fmt.Errorf("failed to create raft dir %s: %w", c.RaftDir, err)
	}
	return nil
}

func LoadFromJSON(path string) (*NodeConfig, error) {
	cfg := DefaultNodeConfig()
	if err := cfg.ApplyJSON(path); err != nil {
		return nil, err
	}
	cfg.Default()
	return &cfg, nil
}

func LoadConfigDefaultFlow() (NodeConfig, error) {
	cfg := DefaultNodeConfig()

	if configPath := os.Getenv(EnvMetadataJsonConfigPath); configPath != "" {
		if err := cfg.ApplyJSON(configPath); err != nil {
			return NodeConfig{}, fmt.Errorf("failed to load config from %s: %w", configPath, err)
		}
	}

	if err := cfg.ApplyEnv(); err != nil {
		return NodeConfig{}, fmt.Errorf("failed to apply env config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return NodeConfig{}, fmt.Errorf("failed to validate config: %w", err)
	}

	return cfg, nil
}

func (c *NodeConfig) ApplyJSON(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	var raw struct {
		NodeID            *string           `json:"node_id"`
		GRPCAddr          *string           `json:"grpc_addr"`
		GRPCAdvertise     *string           `json:"grpc_advertise"`
		RaftAddr          *string           `json:"raft_addr"`
		RaftAdvertise     *string           `json:"raft_advertise"`
		RaftDir           *string           `json:"raft_dir"`
		PeerAddrs         map[string]string `json:"peer_addrs"`
		Bootstrap         *bool             `json:"bootstrap"`
		ReplicationFactor *int              `json:"replication_factor"`
		MinWriteReplicas  *int              `json:"min_write_replicas"`
		SuspectTimeout    json.RawMessage   `json:"suspect_timeout"`
		DeadTimeout       json.RawMessage   `json:"dead_timeout"`
		WatcherInterval   json.RawMessage   `json:"watcher_interval"`
		HeartbeatTimeout  json.RawMessage   `json:"heartbeat_timeout"`
		ElectionTimeout   json.RawMessage   `json:"election_timeout"`
		SnapshotInterval  json.RawMessage   `json:"snapshot_interval"`
		SnapshotThreshold *uint64           `json:"snapshot_threshold"`
		SnapshotRetain    *int              `json:"snapshot_retain"`

		RepairTickInterval   json.RawMessage `json:"repair_tick_interval"`
		RepairJobTimeout     json.RawMessage `json:"repair_job_timeout"`
		MaxRepairAttempts    *int            `json:"max_repair_attempts"`
		RepairRescanInterval json.RawMessage `json:"repair_rescan_interval"`
		DoneJobRetention     json.RawMessage `json:"done_job_retention"`

		UploadLeaseTTL   json.RawMessage `json:"upload_lease_ttl"`
		GCInterval       json.RawMessage `json:"gc_interval"`
		DeleteBatchLimit *int            `json:"delete_batch_limit"`

		Zone   *string `json:"zone"`
		Region *string `json:"region"`
		Geo    *string `json:"geo"`
	}

	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	if raw.NodeID != nil {
		c.NodeID = *raw.NodeID
	}
	if raw.GRPCAddr != nil {
		c.GRPCAddr = *raw.GRPCAddr
	}
	if raw.GRPCAdvertise != nil {
		c.GRPCAdvertise = *raw.GRPCAdvertise
	}
	if raw.RaftAddr != nil {
		c.RaftAddr = *raw.RaftAddr
	}
	if raw.RaftAdvertise != nil {
		c.RaftAdvertise = *raw.RaftAdvertise
	}
	if raw.RaftDir != nil {
		c.RaftDir = *raw.RaftDir
	}
	if raw.PeerAddrs != nil {
		c.PeerAddrs = raw.PeerAddrs
	}
	if raw.Bootstrap != nil {
		c.Bootstrap = *raw.Bootstrap
	}
	if raw.ReplicationFactor != nil {
		c.ReplicationFactor = *raw.ReplicationFactor
	}
	if raw.MinWriteReplicas != nil {
		c.MinWriteReplicas = *raw.MinWriteReplicas
	}
	if raw.SnapshotThreshold != nil {
		c.SnapshotThreshold = *raw.SnapshotThreshold
	}
	if raw.SnapshotRetain != nil {
		c.SnapshotRetain = *raw.SnapshotRetain
	}
	if raw.MaxRepairAttempts != nil {
		c.MaxRepairAttempts = *raw.MaxRepairAttempts
	}
	if raw.DeleteBatchLimit != nil {
		c.DeleteBatchLimit = *raw.DeleteBatchLimit
	}
	if raw.Zone != nil {
		c.Location.Zone = *raw.Zone
	}
	if raw.Region != nil {
		c.Location.Region = *raw.Region
	}
	if raw.Geo != nil {
		geo, err := topology.ParseGeo(*raw.Geo)
		if err != nil {
			return fmt.Errorf("config: geo: %w", err)
		}
		c.Location.Geo = geo
	}

	if err := applyDurationJSON(raw.SuspectTimeout, &c.SuspectTimeout); err != nil {
		return fmt.Errorf("config: suspect_timeout: %w", err)
	}
	if err := applyDurationJSON(raw.DeadTimeout, &c.DeadTimeout); err != nil {
		return fmt.Errorf("config: dead_timeout: %w", err)
	}
	if err := applyDurationJSON(raw.WatcherInterval, &c.WatcherInterval); err != nil {
		return fmt.Errorf("config: watcher_interval: %w", err)
	}
	if err := applyDurationJSON(raw.HeartbeatTimeout, &c.HeartbeatTimeout); err != nil {
		return fmt.Errorf("config: heartbeat_timeout: %w", err)
	}
	if err := applyDurationJSON(raw.ElectionTimeout, &c.ElectionTimeout); err != nil {
		return fmt.Errorf("config: election_timeout: %w", err)
	}
	if err := applyDurationJSON(raw.SnapshotInterval, &c.SnapshotInterval); err != nil {
		return fmt.Errorf("config: snapshot_interval: %w", err)
	}
	if err := applyDurationJSON(raw.RepairTickInterval, &c.RepairTickInterval); err != nil {
		return fmt.Errorf("config: repair_tick_interval: %w", err)
	}
	if err := applyDurationJSON(raw.RepairJobTimeout, &c.RepairJobTimeout); err != nil {
		return fmt.Errorf("config: repair_job_timeout: %w", err)
	}
	if err := applyDurationJSON(raw.RepairRescanInterval, &c.RepairRescanInterval); err != nil {
		return fmt.Errorf("config: repair_rescan_interval: %w", err)
	}
	if err := applyDurationJSON(raw.DoneJobRetention, &c.DoneJobRetention); err != nil {
		return fmt.Errorf("config: done_job_retention: %w", err)
	}
	if err := applyDurationJSON(raw.UploadLeaseTTL, &c.UploadLeaseTTL); err != nil {
		return fmt.Errorf("config: upload_lease_ttl: %w", err)
	}
	if err := applyDurationJSON(raw.GCInterval, &c.GCInterval); err != nil {
		return fmt.Errorf("config: gc_interval: %w", err)
	}

	return nil
}

func (c *NodeConfig) ApplyEnv() error {
	if v := os.Getenv(EnvMetadataNodeID); v != "" {
		c.NodeID = v
	}
	if v := os.Getenv(EnvMetadataGrpcAddr); v != "" {
		c.GRPCAddr = v
	}
	if v := os.Getenv(EnvMetadataGRPCAdvertise); v != "" {
		c.GRPCAdvertise = v
	}
	if v := os.Getenv(EnvMetadataRaftAddr); v != "" {
		c.RaftAddr = v
	}
	if v := os.Getenv(EnvMetadataRaftAdvertise); v != "" {
		c.RaftAdvertise = v
	}
	if v := os.Getenv(EnvMetadataRaftDir); v != "" {
		c.RaftDir = v
	}
	if v := os.Getenv(EnvMetadataPeerAddrs); v != "" {
		c.PeerAddrs = parsePeerAddrs(v)
	}
	if v := os.Getenv(EnvMetadataBootstrap); v != "" {
		parsed, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvMetadataBootstrap, err)
		}
		c.Bootstrap = parsed
	}
	if v := os.Getenv(EnvMetadataReplicationFactor); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvMetadataReplicationFactor, err)
		}
		c.ReplicationFactor = parsed
	}
	if v := os.Getenv(EnvMetadataMinWriteReplicas); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvMetadataMinWriteReplicas, err)
		}
		c.MinWriteReplicas = parsed
	}
	if err := applyDurationEnv(EnvMetadataSuspectTimeout, &c.SuspectTimeout); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataDeadTimeout, &c.DeadTimeout); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataWatcherInterval, &c.WatcherInterval); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataHeartbeatTimeout, &c.HeartbeatTimeout); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataElectionTimeout, &c.ElectionTimeout); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataSnapshotInterval, &c.SnapshotInterval); err != nil {
		return err
	}
	if v := os.Getenv(EnvMetadataSnapshotThreshold); v != "" {
		parsed, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvMetadataSnapshotThreshold, err)
		}
		c.SnapshotThreshold = parsed
	}
	if v := os.Getenv(EnvMetadataSnapshotRetain); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvMetadataSnapshotRetain, err)
		}
		c.SnapshotRetain = parsed
	}
	if err := applyDurationEnv(EnvMetadataRepairTickInterval, &c.RepairTickInterval); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataRepairJobTimeout, &c.RepairJobTimeout); err != nil {
		return err
	}
	if v := os.Getenv(EnvMetadataMaxRepairAttempts); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvMetadataMaxRepairAttempts, err)
		}
		c.MaxRepairAttempts = parsed
	}
	if err := applyDurationEnv(EnvMetadataRepairRescanInterval, &c.RepairRescanInterval); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataDoneJobRetention, &c.DoneJobRetention); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataUploadLeaseTTL, &c.UploadLeaseTTL); err != nil {
		return err
	}
	if err := applyDurationEnv(EnvMetadataGCInterval, &c.GCInterval); err != nil {
		return err
	}
	if v := os.Getenv(EnvMetadataDeleteBatchLimit); v != "" {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid env var %s: %w", EnvMetadataDeleteBatchLimit, err)
		}
		c.DeleteBatchLimit = parsed
	}
	return c.Location.ApplyEnv()
}

func applyDurationJSON(raw json.RawMessage, target *time.Duration) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}

	var asString string
	if err := json.Unmarshal(raw, &asString); err != nil {
		return fmt.Errorf("invalid duration format: %w", err)
	}

	d, err := time.ParseDuration(asString)
	if err != nil {
		return fmt.Errorf("invalid duration value: %w", err)
	}

	*target = d
	return nil
}

func applyDurationEnv(key string, target *time.Duration) error {
	v := os.Getenv(key)
	if v == "" {
		return nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fmt.Errorf("invalid env var %s: %w", key, err)
	}
	*target = d
	return nil
}

func parsePeerAddrs(s string) map[string]string {
	if s == "" {
		return nil
	}

	result := make(map[string]string)
	for pair := range strings.SplitSeq(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) != 2 {
			continue
		}
		nodeID := strings.TrimSpace(parts[0])
		addr := strings.TrimSpace(parts[1])
		if nodeID == "" || addr == "" {
			continue
		}
		result[nodeID] = addr
	}

	if len(result) == 0 {
		return nil
	}
	return result
}

func (c *NodeConfig) Default() {
	if c.NodeID == "" {
		c.NodeID = DefaultNodeID
	}
	if c.GRPCAddr == "" {
		c.GRPCAddr = DefaultGRPCAddr
	}
	if c.RaftAddr == "" {
		c.RaftAddr = DefaultRaftAddr
	}
	if c.RaftDir == "" {
		c.RaftDir = DefaultRaftDir
	}
	if c.ReplicationFactor <= 0 {
		c.ReplicationFactor = DefaultReplicationFactor
	}
	if c.MinWriteReplicas <= 0 {
		c.MinWriteReplicas = min(DefaultMinWriteReplicas, c.ReplicationFactor)
	}
	if c.SuspectTimeout <= 0 {
		c.SuspectTimeout = DefaultSuspectTimeout
	}
	if c.DeadTimeout <= 0 {
		c.DeadTimeout = DefaultDeadTimeout
	}
	if c.WatcherInterval <= 0 {
		c.WatcherInterval = DefaultWatcherInterval
	}
	if c.HeartbeatTimeout <= 0 {
		c.HeartbeatTimeout = DefaultHeartbeatTimeout
	}
	if c.ElectionTimeout <= 0 {
		c.ElectionTimeout = DefaultElectionTimeout
	}
	if c.SnapshotInterval <= 0 {
		c.SnapshotInterval = DefaultSnapshotInterval
	}
	if c.SnapshotThreshold == 0 {
		c.SnapshotThreshold = DefaultSnapshotThreshold
	}
	if c.SnapshotRetain <= 0 {
		c.SnapshotRetain = DefaultSnapshotRetain
	}
	if c.RepairTickInterval <= 0 {
		c.RepairTickInterval = DefaultRepairTickInterval
	}
	if c.RepairJobTimeout <= 0 {
		c.RepairJobTimeout = DefaultRepairJobTimeout
	}
	if c.MaxRepairAttempts <= 0 {
		c.MaxRepairAttempts = DefaultMaxRepairAttempts
	}
	if c.RepairRescanInterval <= 0 {
		c.RepairRescanInterval = DefaultRepairRescanInterval
	}
	if c.DoneJobRetention <= 0 {
		c.DoneJobRetention = DefaultDoneJobRetention
	}
	if c.UploadLeaseTTL <= 0 {
		c.UploadLeaseTTL = DefaultUploadLeaseTTL
	}
	if c.GCInterval <= 0 {
		c.GCInterval = DefaultGCInterval
	}
	if c.DeleteBatchLimit <= 0 {
		c.DeleteBatchLimit = DefaultDeleteBatchLimit
	}
}

// RaftAdvertiseAddr returns the address other nodes should use to reach this
// node's Raft transport: RaftAdvertise if set, otherwise RaftAddr.
func (c NodeConfig) RaftAdvertiseAddr() string {
	if c.RaftAdvertise != "" {
		return c.RaftAdvertise
	}
	return c.RaftAddr
}

func (c *NodeConfig) ReplicationCount() int {
	if c.ReplicationFactor <= 0 {
		return DefaultReplicationFactor
	}
	return c.ReplicationFactor
}
