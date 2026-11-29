package metadata

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadFromJSON(t *testing.T) {
	jsonContent := `{
		"node_id": "node-1",
		"grpc_addr": ":4001",
		"raft_addr": "127.0.0.1:5001",
		"raft_dir": "/tmp/raft",
		"peer_addrs": {"node-2": "127.0.0.1:5002"},
		"bootstrap": true,
		"replication_factor": 5,
		"heartbeat_timeout": "2s",
		"election_timeout": "10s"
	}`

	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0644)
	require.NoError(t, err)

	cfg, err := LoadFromJSON(configPath)
	require.NoError(t, err)

	assert.Equal(t, "node-1", cfg.NodeID)
	assert.Equal(t, ":4001", cfg.GRPCAddr)
	assert.Equal(t, "127.0.0.1:5001", cfg.RaftAddr)
	assert.Equal(t, "/tmp/raft", cfg.RaftDir)
	assert.True(t, cfg.Bootstrap)
	assert.Equal(t, 5, cfg.ReplicationFactor)
	assert.Equal(t, 2*time.Second, cfg.HeartbeatTimeout)
	assert.Equal(t, 10*time.Second, cfg.ElectionTimeout)

	assert.Equal(t, "127.0.0.1:5002", cfg.PeerAddrs["node-2"])
}

func TestLoadFromJSON_FileNotFound(t *testing.T) {
	_, err := LoadFromJSON("/nonexistent/path/config.json")
	assert.Error(t, err)
}

func TestLoadFromJSON_InvalidJSON(t *testing.T) {
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(`{invalid json}`), 0644)
	require.NoError(t, err)

	_, err = LoadFromJSON(configPath)
	assert.Error(t, err)
}

func TestLoadFromJSON_AppliesDefaults(t *testing.T) {
	jsonContent := `{
		"node_id": "node-1",
		"grpc_addr": ":4001",
		"raft_addr": "127.0.0.1:5001",
		"raft_dir": "/tmp/raft"
	}`

	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0644)
	require.NoError(t, err)

	cfg, err := LoadFromJSON(configPath)
	require.NoError(t, err)

	assert.Equal(t, DefaultReplicationFactor, cfg.ReplicationFactor)
	assert.Equal(t, DefaultSuspectTimeout, cfg.SuspectTimeout)
	assert.Equal(t, DefaultDeadTimeout, cfg.DeadTimeout)
	assert.Equal(t, DefaultHeartbeatTimeout, cfg.HeartbeatTimeout)
}

func TestApplyJSON_ReadsAdvertise(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{
		"raft_addr": "0.0.0.0:5001",
		"raft_advertise": "meta-1:5001",
		"grpc_addr": "0.0.0.0:4001",
		"grpc_advertise": "meta-1:4001"
	}`), 0644))

	cfg := DefaultNodeConfig()
	require.NoError(t, cfg.ApplyJSON(configPath))

	assert.Equal(t, "meta-1:5001", cfg.RaftAdvertise)
	assert.Equal(t, "meta-1:4001", cfg.GRPCAdvertise)
}

func TestApplyEnv_ReadsGRPCAdvertise(t *testing.T) {
	t.Setenv(EnvMetadataGRPCAdvertise, "meta-1:4001")
	cfg := DefaultNodeConfig()
	require.NoError(t, cfg.ApplyEnv())
	assert.Equal(t, "meta-1:4001", cfg.GRPCAdvertise)
}

func TestRepairDefaults(t *testing.T) {
	cfg := DefaultNodeConfig()
	assert.Equal(t, 5*time.Second, cfg.RepairTickInterval)
	assert.Equal(t, 2*time.Minute, cfg.RepairJobTimeout)
	assert.Equal(t, 8, cfg.MaxRepairAttempts)
	assert.Equal(t, 60*time.Second, cfg.RepairRescanInterval)
	assert.Equal(t, time.Hour, cfg.DoneJobRetention)
}

func TestApplyJSON_ReadsRepairSettings(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{
		"repair_tick_interval": "1s",
		"repair_job_timeout": "30s",
		"max_repair_attempts": 3,
		"repair_rescan_interval": "10s",
		"done_job_retention": "5m"
	}`), 0644))

	cfg := DefaultNodeConfig()
	require.NoError(t, cfg.ApplyJSON(configPath))

	assert.Equal(t, time.Second, cfg.RepairTickInterval)
	assert.Equal(t, 30*time.Second, cfg.RepairJobTimeout)
	assert.Equal(t, 3, cfg.MaxRepairAttempts)
	assert.Equal(t, 10*time.Second, cfg.RepairRescanInterval)
	assert.Equal(t, 5*time.Minute, cfg.DoneJobRetention)
}

func TestApplyEnv_ReadsRepairSettings(t *testing.T) {
	t.Setenv(EnvMetadataRepairTickInterval, "2s")
	t.Setenv(EnvMetadataRepairJobTimeout, "45s")
	t.Setenv(EnvMetadataMaxRepairAttempts, "4")
	t.Setenv(EnvMetadataRepairRescanInterval, "20s")
	t.Setenv(EnvMetadataDoneJobRetention, "2h")

	cfg := DefaultNodeConfig()
	require.NoError(t, cfg.ApplyEnv())

	assert.Equal(t, 2*time.Second, cfg.RepairTickInterval)
	assert.Equal(t, 45*time.Second, cfg.RepairJobTimeout)
	assert.Equal(t, 4, cfg.MaxRepairAttempts)
	assert.Equal(t, 20*time.Second, cfg.RepairRescanInterval)
	assert.Equal(t, 2*time.Hour, cfg.DoneJobRetention)
}

func TestApplyEnv_RejectsBadMaxRepairAttempts(t *testing.T) {
	t.Setenv(EnvMetadataMaxRepairAttempts, "many")
	cfg := DefaultNodeConfig()
	assert.Error(t, cfg.ApplyEnv())
}

func TestGCDefaults(t *testing.T) {
	cfg := DefaultNodeConfig()
	assert.Equal(t, time.Hour, cfg.UploadLeaseTTL)
	assert.Equal(t, 30*time.Second, cfg.GCInterval)
	assert.Equal(t, 1000, cfg.DeleteBatchLimit)
}

func TestApplyJSON_ReadsGCSettings(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{
		"upload_lease_ttl": "10m",
		"gc_interval": "5s",
		"delete_batch_limit": 50
	}`), 0644))

	cfg := DefaultNodeConfig()
	require.NoError(t, cfg.ApplyJSON(configPath))

	assert.Equal(t, 10*time.Minute, cfg.UploadLeaseTTL)
	assert.Equal(t, 5*time.Second, cfg.GCInterval)
	assert.Equal(t, 50, cfg.DeleteBatchLimit)
}

func TestApplyEnv_ReadsGCSettings(t *testing.T) {
	t.Setenv(EnvMetadataUploadLeaseTTL, "2h")
	t.Setenv(EnvMetadataGCInterval, "1m")
	t.Setenv(EnvMetadataDeleteBatchLimit, "200")

	cfg := DefaultNodeConfig()
	require.NoError(t, cfg.ApplyEnv())

	assert.Equal(t, 2*time.Hour, cfg.UploadLeaseTTL)
	assert.Equal(t, time.Minute, cfg.GCInterval)
	assert.Equal(t, 200, cfg.DeleteBatchLimit)
}

func TestApplyEnv_RejectsBadDeleteBatchLimit(t *testing.T) {
	t.Setenv(EnvMetadataDeleteBatchLimit, "lots")
	cfg := DefaultNodeConfig()
	assert.Error(t, cfg.ApplyEnv())
}

func TestRaftAdvertiseAddr(t *testing.T) {
	cfg := NodeConfig{RaftAddr: "0.0.0.0:5001"}
	assert.Equal(t, "0.0.0.0:5001", cfg.RaftAdvertiseAddr())
	cfg.RaftAdvertise = "meta-1:5001"
	assert.Equal(t, "meta-1:5001", cfg.RaftAdvertiseAddr())
}
