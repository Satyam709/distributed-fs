package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadFromJSON(t *testing.T) {
	jsonContent := `{
		"node_id": "storage-1",
		"grpc_addr": ":4100",
		"metadata_addrs": [":3100"],
		"data_dir": "/tmp/storage",
		"timeout": "30s",
		"heartbeat_interval": "5s",
		"replication_factor": 2
	}`

	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0o644)
	require.NoError(t, err)

	cfg, err := LoadFromJSON(configPath)
	require.NoError(t, err)
	require.NotNil(t, cfg, "cfg must not be nil")

	assert.Equal(t, "storage-1", cfg.NodeID)
	assert.Equal(t, ":4100", cfg.GRPCAddr)
	assert.Equal(t, []string{":3100"}, cfg.MetadataAddrs)
	assert.Equal(t, "/tmp/storage", cfg.DataDir)
	assert.Equal(t, 30*time.Second, cfg.Timeout)
	assert.Equal(t, 5*time.Second, cfg.HeartbeatInterval)
	assert.Equal(t, 2, cfg.ReplicationFactor)
}

func TestLoadFromJSON_FileNotFound(t *testing.T) {
	_, err := LoadFromJSON("/nonexistent/path/config.json")
	assert.Error(t, err)
}

func TestLoadFromJSON_InvalidJSON(t *testing.T) {
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(`{invalid json}`), 0o644)
	require.NoError(t, err)

	_, err = LoadFromJSON(configPath)
	assert.Error(t, err)
}

func TestLoadFromJSON_AppliesDefaults(t *testing.T) {
	jsonContent := `{
		"metadata_addrs": [":3100"]
	}`

	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0o644)
	require.NoError(t, err)

	cfg, err := LoadFromJSON(configPath)
	require.NoError(t, err)
	require.NotNil(t, cfg, "cfg must not be nil")

	assert.Equal(t, DefaultStorageGRPCAddr, cfg.GRPCAddr)
	assert.Equal(t, DefaultStorageDataDir, cfg.DataDir)
	assert.Equal(t, DefaultStorageTimeout, cfg.Timeout)
	assert.Equal(t, DefaultStorageHeartbeatInterval, cfg.HeartbeatInterval)
	assert.Equal(t, DefaultStorageReplicationFactor, cfg.ReplicationFactor)
}

func TestDefaultConfig(t *testing.T) {
	defConfig := DefaultStorageNodeConfig()
	assert.Equal(t, defConfig.DataDir, DefaultStorageDataDir)
	assert.Equal(t, defConfig.GRPCAddr, DefaultStorageGRPCAddr)
	assert.Equal(t, defConfig.HeartbeatInterval, DefaultStorageHeartbeatInterval)
	assert.Equal(t, defConfig.MetadataAddrs, []string{DefaultStorageMetadataAddr})
	// assert.Equal(t, defConfig.NodeID, DefaultStorageDataDir)
	assert.Equal(t, defConfig.ReplicationFactor, DefaultStorageReplicationFactor)
	assert.Equal(t, defConfig.Timeout, DefaultStorageTimeout)
}

func TestLoadConfigDefaultFlow_DefaultsOnly(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	require.NotNil(t, cfg)
	assert.Equal(t, DefaultStorageGRPCAddr, cfg.GRPCAddr)
	assert.Equal(t, []string{DefaultStorageMetadataAddr}, cfg.MetadataAddrs)
	assert.Equal(t, DefaultStorageDataDir, cfg.DataDir)
	assert.Equal(t, DefaultStorageReplicationFactor, cfg.ReplicationFactor)
}

func TestLoadConfigDefaultFlow_WithEnvOverride(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	t.Setenv(EnvStorageGrpcAddr, ":5000")
	t.Setenv(EnvStorageDataDir, "/custom/data")
	t.Setenv(EnvStorageReplicationFactor, "5")

	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	require.NotNil(t, cfg)
	assert.Equal(t, ":5000", cfg.GRPCAddr)
	assert.Equal(t, "/custom/data", cfg.DataDir)
	assert.Equal(t, 5, cfg.ReplicationFactor)
}

func TestLoadConfigDefaultFlow_JSONOverridesDefaults(t *testing.T) {
	jsonContent := `{"grpc_addr": ":4500", "replication_factor": 4}`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0o644)
	require.NoError(t, err)

	t.Setenv(EnvStorageJsonConfigPath, configPath)

	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	require.NotNil(t, cfg)
	assert.Equal(t, ":4500", cfg.GRPCAddr)
	assert.Equal(t, 4, cfg.ReplicationFactor)
	assert.Equal(t, DefaultStorageDataDir, cfg.DataDir)
}

func TestLoadConfigDefaultFlow_EnvOverridesJSON(t *testing.T) {
	jsonContent := `{"grpc_addr": ":4500", "replication_factor": 4}`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0o644)
	require.NoError(t, err)

	t.Setenv(EnvStorageJsonConfigPath, configPath)
	t.Setenv(EnvStorageGrpcAddr, ":6000")

	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	require.NotNil(t, cfg)
	assert.Equal(t, ":6000", cfg.GRPCAddr, "env should override JSON")
	assert.Equal(t, 4, cfg.ReplicationFactor)
}

func TestLoadConfigDefaultFlow_InvalidJSONPath(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "/nonexistent/path/config.json")

	_, err := LoadConfigDefaultFlow()
	assert.Error(t, err)
}

func TestLoadConfigDefaultFlow_InvalidEnvDuration(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	t.Setenv(EnvStorageTimeout, "invalid-duration")

	_, err := LoadConfigDefaultFlow()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid env var STORAGE_TIMEOUT")
}

func TestApplyEnv_InvalidReplicationFactor(t *testing.T) {
	t.Setenv(EnvStorageReplicationFactor, "not-a-number")

	cfg := DefaultStorageNodeConfig()
	err := cfg.ApplyEnv()

	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid env var STORAGE_REPLICATION_FACTOR")
}

func TestAdvertiseAddr_Env(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	t.Setenv(EnvStorageAdvertiseAddr, "storage-1:4000")

	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, "storage-1:4000", cfg.AdvertiseAddr)
	assert.Equal(t, DefaultStorageGRPCAddr, cfg.GRPCAddr)
}

func TestAdvertiseAddr_JSON(t *testing.T) {
	jsonContent := `{"advertise_addr": "storage-2:4000", "grpc_addr": ":4000"}`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0o644)
	require.NoError(t, err)

	t.Setenv(EnvStorageJsonConfigPath, configPath)
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, "storage-2:4000", cfg.AdvertiseAddr)
}

func TestAdvertiseAddr_EnvOverridesJSON(t *testing.T) {
	jsonContent := `{"advertise_addr": "json-addr:4000"}`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.json")
	err := os.WriteFile(configPath, []byte(jsonContent), 0o644)
	require.NoError(t, err)

	t.Setenv(EnvStorageJsonConfigPath, configPath)
	t.Setenv(EnvStorageAdvertiseAddr, "env-addr:4000")
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, "env-addr:4000", cfg.AdvertiseAddr)
}

func TestAdvertiseAddr_EmptyByDefault(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Empty(t, cfg.AdvertiseAddr)
}

func TestCapacityBytes_DefaultIsDiskLimited(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Zero(t, cfg.CapacityBytes, "0 means limited only by filesystem free space")
}

func TestCapacityBytes_JSONAndEnv(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{"capacity_bytes": 1048576}`), 0o644))

	t.Setenv(EnvStorageJsonConfigPath, configPath)
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, uint64(1<<20), cfg.CapacityBytes)

	t.Setenv(EnvStorageCapacityBytes, "2048")
	cfg, err = LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, uint64(2048), cfg.CapacityBytes, "env overrides JSON")
}

func TestCapacityBytes_RejectsInvalid(t *testing.T) {
	for _, v := range []string{"-1", "lots", "1.5"} {
		t.Run(v, func(t *testing.T) {
			t.Setenv(EnvStorageCapacityBytes, v)
			err := DefaultStorageNodeConfig().ApplyEnv()
			require.Error(t, err)
			assert.Contains(t, err.Error(), "invalid env var STORAGE_CAPACITY_BYTES")
		})
	}

	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{"capacity_bytes": -5}`), 0o644))
	_, err := LoadFromJSON(configPath)
	assert.Error(t, err, "negative capacity_bytes must be rejected")
}

func TestHeartbeatAndShutdownSettings_DefaultsJSONAndEnv(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, DefaultStorageFullBlockReportInterval, cfg.FullBlockReportInterval)
	assert.Equal(t, DefaultStorageShutdownTimeout, cfg.ShutdownTimeout)

	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath,
		[]byte(`{"full_block_report_interval": "2m", "shutdown_timeout": "7s"}`), 0o644))
	t.Setenv(EnvStorageJsonConfigPath, configPath)
	cfg, err = LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, 2*time.Minute, cfg.FullBlockReportInterval)
	assert.Equal(t, 7*time.Second, cfg.ShutdownTimeout)

	t.Setenv(EnvStorageFullBlockReportInterval, "90s")
	t.Setenv(EnvStorageShutdownTimeout, "3s")
	cfg, err = LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, 90*time.Second, cfg.FullBlockReportInterval, "env overrides JSON")
	assert.Equal(t, 3*time.Second, cfg.ShutdownTimeout)
}

func TestValidate_RejectsNonPositiveIntervals(t *testing.T) {
	cases := map[string]func(*StorageNodeConfig){
		"HeartbeatInterval":       func(c *StorageNodeConfig) { c.HeartbeatInterval = 0 },
		"FullBlockReportInterval": func(c *StorageNodeConfig) { c.FullBlockReportInterval = -time.Second },
		"ShutdownTimeout":         func(c *StorageNodeConfig) { c.ShutdownTimeout = 0 },
	}
	for field, mutate := range cases {
		t.Run(field, func(t *testing.T) {
			cfg := DefaultStorageNodeConfig()
			mutate(cfg)
			err := cfg.Validate()
			require.Error(t, err)
			assert.Contains(t, err.Error(), field)
		})
	}
}

func TestPipelineSettings_DefaultsJSONAndEnv(t *testing.T) {
	t.Setenv(EnvStorageJsonConfigPath, "")
	cfg, err := LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, 16, cfg.PipelineWindow)
	assert.Equal(t, 30*time.Second, cfg.PipelineAckTimeout)

	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath,
		[]byte(`{"pipeline_window": 8, "pipeline_ack_timeout": "12s"}`), 0o644))
	t.Setenv(EnvStorageJsonConfigPath, configPath)
	cfg, err = LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, 8, cfg.PipelineWindow)
	assert.Equal(t, 12*time.Second, cfg.PipelineAckTimeout)

	t.Setenv(EnvStoragePipelineWindow, "32")
	t.Setenv(EnvStoragePipelineAckTimeout, "45s")
	cfg, err = LoadConfigDefaultFlow()
	require.NoError(t, err)
	assert.Equal(t, 32, cfg.PipelineWindow, "env overrides JSON")
	assert.Equal(t, 45*time.Second, cfg.PipelineAckTimeout)
}

func TestPipelineSettings_RejectsNonPositive(t *testing.T) {
	cases := map[string]func(*StorageNodeConfig){
		"PipelineWindow":     func(c *StorageNodeConfig) { c.PipelineWindow = 0 },
		"PipelineAckTimeout": func(c *StorageNodeConfig) { c.PipelineAckTimeout = -time.Second },
	}
	for field, mutate := range cases {
		t.Run(field, func(t *testing.T) {
			cfg := DefaultStorageNodeConfig()
			mutate(cfg)
			err := cfg.Validate()
			require.Error(t, err)
			assert.Contains(t, err.Error(), field)
		})
	}

	for env, v := range map[string]string{
		EnvStoragePipelineWindow:     "-2",
		EnvStoragePipelineAckTimeout: "0s",
	} {
		t.Run(env, func(t *testing.T) {
			t.Setenv(EnvStorageJsonConfigPath, "")
			t.Setenv(env, v)
			_, err := LoadConfigDefaultFlow()
			assert.Error(t, err)
		})
	}

	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{"pipeline_window": 0}`), 0o644))
	t.Setenv(EnvStorageJsonConfigPath, configPath)
	_, err := LoadConfigDefaultFlow()
	assert.Error(t, err, "pipeline_window 0 in JSON must be rejected")

	t.Setenv(EnvStoragePipelineWindow, "many")
	assert.Error(t, DefaultStorageNodeConfig().ApplyEnv())
}

func TestConfig_DFSGeoInvalid(t *testing.T) {
	for _, v := range []string{"91,0", "0,181", "abc", "1", "1,2,3"} {
		t.Run(v, func(t *testing.T) {
			t.Setenv(EnvStorageJsonConfigPath, "")
			t.Setenv(topology.EnvGeo, v)
			_, err := LoadConfigDefaultFlow()
			require.Error(t, err)
			assert.Contains(t, err.Error(), topology.EnvGeo)
		})
	}

	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{"geo": "-95,0"}`), 0o644))
	_, err := LoadFromJSON(configPath)
	assert.Error(t, err, "an out-of-range JSON geo must be rejected")
}

func TestConfig_Location_JSONAndEnv(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath,
		[]byte(`{"zone": "z-json", "region": "r-json", "geo": "12.5,77.5"}`), 0o644))
	cfg, err := LoadFromJSON(configPath)
	require.NoError(t, err)
	assert.Equal(t, topology.Location{Zone: "z-json", Region: "r-json", Geo: &topology.Geo{Lat: 12.5, Lon: 77.5}},
		cfg.Location)

	t.Setenv(topology.EnvZone, "z-env")
	t.Setenv(topology.EnvRegion, "r-env")
	t.Setenv(topology.EnvGeo, "-1,-2")
	require.NoError(t, cfg.ApplyEnv())
	assert.Equal(t, topology.Location{Zone: "z-env", Region: "r-env", Geo: &topology.Geo{Lat: -1, Lon: -2}},
		cfg.Location, "env overrides JSON")

	assert.Equal(t, topology.Location{}, DefaultStorageNodeConfig().Location, "location is optional")
}
