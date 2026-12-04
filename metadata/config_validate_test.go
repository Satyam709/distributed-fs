package metadata

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validConfig(t *testing.T) NodeConfig {
	t.Helper()
	cfg := DefaultNodeConfig()
	cfg.RaftDir = t.TempDir()
	return cfg
}

func TestValidate_WatcherTimeoutOrdering(t *testing.T) {
	cfg := validConfig(t)
	require.NoError(t, cfg.Validate(), "defaults must be valid")

	cases := []struct {
		name                    string
		interval, suspect, dead time.Duration
		ok                      bool
	}{
		{"ordered", time.Second, 3 * time.Second, 6 * time.Second, true},
		{"interval == suspect", 3 * time.Second, 3 * time.Second, 6 * time.Second, false},
		{"suspect == dead", time.Second, 6 * time.Second, 6 * time.Second, false},
		{"dead < suspect", time.Second, 10 * time.Second, 5 * time.Second, false},
		{"zero interval", 0, 3 * time.Second, 6 * time.Second, false},
		{"negative dead", time.Second, 3 * time.Second, -time.Second, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig(t)
			c.WatcherInterval, c.SuspectTimeout, c.DeadTimeout = tc.interval, tc.suspect, tc.dead
			err := c.Validate()
			if tc.ok {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestValidate_WorkerSettingsMustBePositive(t *testing.T) {
	cases := map[string]func(*NodeConfig){
		"RepairTickInterval":   func(c *NodeConfig) { c.RepairTickInterval = 0 },
		"RepairJobTimeout":     func(c *NodeConfig) { c.RepairJobTimeout = -time.Second },
		"MaxRepairAttempts":    func(c *NodeConfig) { c.MaxRepairAttempts = 0 },
		"RepairRescanInterval": func(c *NodeConfig) { c.RepairRescanInterval = 0 },
		"DoneJobRetention":     func(c *NodeConfig) { c.DoneJobRetention = -time.Hour },
		"UploadLeaseTTL":       func(c *NodeConfig) { c.UploadLeaseTTL = 0 },
		"GCInterval":           func(c *NodeConfig) { c.GCInterval = -time.Second },
		"DeleteBatchLimit":     func(c *NodeConfig) { c.DeleteBatchLimit = 0 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			c := validConfig(t)
			mutate(&c)
			assert.ErrorContains(t, c.Validate(), name)
		})
	}
}

func TestValidate_MinWriteReplicas(t *testing.T) {
	c := validConfig(t)
	assert.Equal(t, DefaultMinWriteReplicas, c.MinWriteReplicas)
	require.NoError(t, c.Validate())

	for _, w := range []int{0, -1, c.ReplicationFactor + 1} {
		c := validConfig(t)
		c.MinWriteReplicas = w
		assert.ErrorContains(t, c.Validate(), "MinWriteReplicas", "W=%d", w)
	}

	c = validConfig(t)
	c.MinWriteReplicas = c.ReplicationFactor
	assert.NoError(t, c.Validate(), "W == RF is allowed")
}

// Every chunk is written through one chain of RF nodes, which the
// WriteChunk protocol caps at pipeline.MaxChainLength.
func TestValidate_ReplicationFactorFitsChain(t *testing.T) {
	c := validConfig(t)
	c.ReplicationFactor = pipeline.MaxChainLength
	require.NoError(t, c.Validate(), "RF == MaxChainLength is allowed")

	c = validConfig(t)
	c.ReplicationFactor = pipeline.MaxChainLength + 1
	assert.ErrorContains(t, c.Validate(), "ReplicationFactor")
}

func TestApplyEnvAndJSON_MinWriteReplicas(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{"min_write_replicas": 3}`), 0644))
	cfg := DefaultNodeConfig()
	require.NoError(t, cfg.ApplyJSON(configPath))
	assert.Equal(t, 3, cfg.MinWriteReplicas)

	t.Setenv(EnvMetadataMinWriteReplicas, "1")
	require.NoError(t, cfg.ApplyEnv())
	assert.Equal(t, 1, cfg.MinWriteReplicas)

	t.Setenv(EnvMetadataMinWriteReplicas, "two")
	assert.Error(t, cfg.ApplyEnv())
}

func TestConfig_DFSGeoInvalid(t *testing.T) {
	for _, v := range []string{"91,0", "0,181", "abc", "1", "1,2,3"} {
		t.Run(v, func(t *testing.T) {
			t.Setenv(EnvMetadataJsonConfigPath, "")
			t.Setenv(EnvMetadataRaftDir, t.TempDir())
			t.Setenv(topology.EnvGeo, v)
			_, err := LoadConfigDefaultFlow()
			require.Error(t, err)
			assert.Contains(t, err.Error(), topology.EnvGeo)
		})
	}

	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath, []byte(`{"geo": "0,200"}`), 0o644))
	_, err := LoadFromJSON(configPath)
	assert.Error(t, err, "an out-of-range JSON geo must be rejected")
}

func TestConfig_Location_JSONAndEnv(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(configPath,
		[]byte(`{"zone": "z-json", "region": "r-json", "geo": " 12.5 , 77.5 "}`), 0o644))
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

	assert.Equal(t, topology.Location{}, DefaultNodeConfig().Location, "location is optional")
}
