package metadata

import (
	"testing"
	"time"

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
