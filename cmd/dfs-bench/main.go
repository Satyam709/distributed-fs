// Command dfs-bench uploads and then downloads a set of equal-sized files
// through the dfsclient SDK and reports per-file latency and phase
// throughput as JSON.
//
// It imports only the standard library and client/dfsclient, so that
// scripts/bench.sh can copy it into an older ref's worktree and build it
// there against that ref's SDK.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
)

// Result is the JSON document dfs-bench writes.
type Result struct {
	Label       string  `json:"label"`
	Ref         string  `json:"ref"`
	Upload      Summary `json:"upload"`
	Download    Summary `json:"download"`
	Files       int     `json:"files"`
	Size        int64   `json:"size"`
	Concurrency int     `json:"concurrency"`
}

type config struct {
	meta        []string
	files       int
	size        int64
	chunkSize   int64
	concurrency int
	label       string
	ref         string
	out         string
	download    bool
}

func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "dfs-bench:", err)
		os.Exit(2)
	}
	if err := run(context.Background(), cfg); err != nil {
		fmt.Fprintln(os.Stderr, "dfs-bench:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string) (config, error) {
	var cfg config
	fs := flag.NewFlagSet("dfs-bench", flag.ContinueOnError)
	meta := fs.String("meta", "", "comma-separated metadata addresses (required)")
	fs.IntVar(&cfg.files, "files", 20, "number of files")
	fs.Int64Var(&cfg.size, "size", 64<<20, "size of each file in bytes")
	fs.Int64Var(&cfg.chunkSize, "chunk-size", 0, "chunk size in bytes (default: -size, so each file is one chunk)")
	fs.IntVar(&cfg.concurrency, "concurrency", 4, "files transferred at once")
	fs.StringVar(&cfg.label, "label", "", "label recorded in the output")
	fs.StringVar(&cfg.ref, "ref", "", "git ref recorded in the output (informational)")
	fs.StringVar(&cfg.out, "out", "", "JSON output path (stdout if empty)")
	fs.BoolVar(&cfg.download, "download", true, "also download every file after the uploads")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	for _, a := range strings.Split(*meta, ",") {
		if a = strings.TrimSpace(a); a != "" {
			cfg.meta = append(cfg.meta, a)
		}
	}
	if cfg.chunkSize == 0 {
		cfg.chunkSize = cfg.size
	}
	switch {
	case len(cfg.meta) == 0:
		return cfg, errors.New("-meta is required")
	case cfg.files < 1:
		return cfg, errors.New("-files must be at least 1")
	case cfg.size < 8:
		return cfg, errors.New("-size must be at least 8 bytes")
	case cfg.concurrency < 1:
		return cfg, errors.New("-concurrency must be at least 1")
	}
	return cfg, nil
}

func run(ctx context.Context, cfg config) error {
	tmp, err := os.MkdirTemp("", "dfs-bench-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmp) }()

	client, err := dfsclient.New(
		dfsclient.WithMetadataAddrs(cfg.meta...),
		dfsclient.WithChunkSize(cfg.chunkSize),
		dfsclient.WithManifestDir(filepath.Join(tmp, "manifests")),
	)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()

	// One random payload, shared read-only by every upload. Each file's
	// first 8 bytes are replaced with its index so that no two files match.
	payload := make([]byte, cfg.size)
	if _, err := rand.Read(payload); err != nil {
		return err
	}
	prefix := fmt.Sprintf("bench-%s-%d", sanitize(cfg.label), time.Now().UnixNano())
	names := make([]string, cfg.files)
	for i := range names {
		names[i] = fmt.Sprintf("%s-%03d", prefix, i)
	}

	res := Result{Label: cfg.label, Ref: cfg.ref, Files: cfg.files, Size: cfg.size, Concurrency: cfg.concurrency}

	res.Upload, err = phase(ctx, cfg, func(ctx context.Context, i int) error {
		var idx [8]byte
		binary.BigEndian.PutUint64(idx[:], uint64(i))
		r := io.MultiReader(bytes.NewReader(idx[:]), bytes.NewReader(payload[8:]))
		_, err := client.UploadReader(ctx, r, cfg.size, names[i], nil)
		return err
	})
	if err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	fmt.Fprintf(os.Stderr, "dfs-bench: upload   %+v\n", res.Upload)

	if cfg.download {
		res.Download, err = phase(ctx, cfg, func(ctx context.Context, i int) error {
			out := filepath.Join(tmp, names[i])
			defer func() { _ = os.Remove(out) }()
			got, err := client.Download(ctx, names[i], out, nil)
			if err != nil {
				return err
			}
			if got.TotalSize != cfg.size {
				return fmt.Errorf("%s: downloaded %d bytes, want %d", names[i], got.TotalSize, cfg.size)
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("download: %w", err)
		}
		fmt.Fprintf(os.Stderr, "dfs-bench: download %+v\n", res.Download)
	}

	return writeResult(cfg.out, res)
}

// phase runs op for every file index on cfg.concurrency workers and
// summarizes the per-file durations against the phase's wall clock. The
// first error cancels the rest of the phase.
func phase(ctx context.Context, cfg config, op func(ctx context.Context, i int) error) (Summary, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int)
	durations := make([]time.Duration, cfg.files)
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	start := time.Now()
	for range cfg.concurrency {
		wg.Go(func() {
			for i := range jobs {
				t0 := time.Now()
				if err := op(ctx, i); err != nil {
					errOnce.Do(func() { firstErr = err; cancel() })
					continue
				}
				durations[i] = time.Since(t0)
			}
		})
	}
feed:
	for i := range cfg.files {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()
	wall := time.Since(start)
	if firstErr != nil {
		return Summary{}, firstErr
	}
	return Summarize(durations, cfg.size, wall), nil
}

func writeResult(path string, res Result) error {
	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if path == "" {
		_, err = os.Stdout.Write(data)
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

// sanitize keeps a label usable inside a remote file name.
func sanitize(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			return r
		}
		return '_'
	}, s)
}
