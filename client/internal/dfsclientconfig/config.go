package dfsclientconfig

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/internal/retry"
)

const (
	MinChunkSize = 64 * 1024
	MaxChunkSize = 64 * 1024 * 1024
)

type Config struct {
	MetadataAddrs        []string
	ChunkSize            int64
	MaxParallelUploads   int
	MaxParallelDownloads int
	ManifestDir          string
	OutputDir            string
	RetryAttempts        int
	RetryBaseBackoff     time.Duration
	RetryMaxBackoff      time.Duration
	RPCTimeout           time.Duration
	// PipelineWindow is the most WriteChunk packets in flight per chunk.
	PipelineWindow int
	// PipelineAckTimeout is the base ack timeout: the oldest unacked
	// WriteChunk packet may wait pipeline.ChainAckTimeout(base, len(chain))
	// for its ack before the write is given up.
	PipelineAckTimeout time.Duration
}

func DefaultConfig() *Config {
	return &Config{
		MetadataAddrs:        []string{"localhost:50050"},
		ChunkSize:            4 * 1024 * 1024,
		MaxParallelUploads:   4,
		MaxParallelDownloads: 4,
		ManifestDir:          defaultManifestDir(),
		OutputDir:            ".",
		RetryAttempts:        5,
		RetryBaseBackoff:     100 * time.Millisecond,
		RetryMaxBackoff:      5 * time.Second,
		RPCTimeout:           10 * time.Second,
		PipelineWindow:       pipeline.DefaultWindow,
		PipelineAckTimeout:   pipeline.DefaultAckTimeout,
	}
}

// defaultManifestDir is dfs/manifests under the user's cache dir, or
// .dfs/manifests when there is no cache dir.
func defaultManifestDir() string {
	cacheDir, err := os.UserCacheDir()
	if err != nil {
		return filepath.Join(".dfs", "manifests")
	}
	return filepath.Join(cacheDir, "dfs", "manifests")
}

func (c *Config) RetryPolicy() retry.Policy {
	return retry.Policy{
		MaxAttempts: c.RetryAttempts,
		Base:        c.RetryBaseBackoff,
		Max:         c.RetryMaxBackoff,
		Multiplier:  2.0,
	}
}

func (c *Config) Validate() error {
	if c.ChunkSize < MinChunkSize || c.ChunkSize > MaxChunkSize {
		return fmt.Errorf("dfsclientconfig: chunk_size %d out of range [%d, %d]",
			c.ChunkSize, MinChunkSize, MaxChunkSize)
	}
	if c.RetryAttempts < 1 {
		return fmt.Errorf("dfsclientconfig: RetryAttempts must be >= 1, got %d", c.RetryAttempts)
	}
	if c.RetryBaseBackoff <= 0 {
		return fmt.Errorf("dfsclientconfig: RetryBaseBackoff must be > 0, got %v", c.RetryBaseBackoff)
	}
	if c.RetryMaxBackoff < c.RetryBaseBackoff {
		return fmt.Errorf("dfsclientconfig: RetryMaxBackoff (%v) must be >= RetryBaseBackoff (%v)",
			c.RetryMaxBackoff, c.RetryBaseBackoff)
	}
	if c.RPCTimeout <= 0 {
		return fmt.Errorf("dfsclientconfig: RPCTimeout must be > 0, got %v", c.RPCTimeout)
	}
	if c.PipelineWindow <= 0 {
		return fmt.Errorf("dfsclientconfig: PipelineWindow must be > 0, got %d", c.PipelineWindow)
	}
	if c.PipelineAckTimeout <= 0 {
		return fmt.Errorf("dfsclientconfig: PipelineAckTimeout must be > 0, got %v", c.PipelineAckTimeout)
	}
	return nil
}

func LoadFromEnv() *Config {
	cfg := DefaultConfig()

	if val := os.Getenv("METADATA_ADDRS"); val != "" {
		cfg.MetadataAddrs = strings.Split(val, ",")
	}
	if val := os.Getenv("CHUNK_SIZE"); val != "" {
		if i, err := strconv.ParseInt(val, 10, 64); err == nil {
			cfg.ChunkSize = i
		}
	}
	if val := os.Getenv("MAX_PARALLEL_UPLOADS"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.MaxParallelUploads = i
		}
	}
	if val := os.Getenv("MAX_PARALLEL_DOWNLOADS"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.MaxParallelDownloads = i
		}
	}
	if val := os.Getenv("MANIFEST_DIR"); val != "" {
		cfg.ManifestDir = val
	}
	if val := os.Getenv("OUTPUT_DIR"); val != "" {
		cfg.OutputDir = val
	}
	if val := os.Getenv("RETRY_ATTEMPTS"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.RetryAttempts = i
		}
	}
	if val := os.Getenv("RETRY_BASE_BACKOFF"); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			cfg.RetryBaseBackoff = d
		}
	}
	if val := os.Getenv("RETRY_MAX_BACKOFF"); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			cfg.RetryMaxBackoff = d
		}
	}
	if val := os.Getenv("RPC_TIMEOUT"); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			cfg.RPCTimeout = d
		}
	}
	if val := os.Getenv("PIPELINE_WINDOW"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.PipelineWindow = i
		}
	}
	if val := os.Getenv("PIPELINE_ACK_TIMEOUT"); val != "" {
		if d, err := time.ParseDuration(val); err == nil {
			cfg.PipelineAckTimeout = d
		}
	}

	return cfg
}
