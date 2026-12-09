package dfsclient

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/satyam709/distributed-fs/client/internal/dfsclientconfig"
	"github.com/satyam709/distributed-fs/client/internal/manifest"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestClient(t *testing.T, meta *metadataclient.MockClient) *Client {
	t.Helper()
	cfg := dfsclientconfig.DefaultConfig()
	cfg.ChunkSize = 1024
	cfg.RetryAttempts = 1
	cfg.ManifestDir = filepath.Join(t.TempDir(), "manifests")
	return newFromDeps(cfg, meta, storageclient.NewMockClient(), manifest.NewManager(cfg.ManifestDir))
}

// manifestFiles lists the manifests in dir, skipping UploadReader's temp dir.
func manifestFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []string
	for _, e := range entries {
		if e.Name() != ".tmp" {
			out = append(out, e.Name())
		}
	}
	return out
}

// UploadReader deletes its temp source file, so the manifest of a failed
// upload could never be resumed: it must not be left behind.
func TestUploadReader_FailureLeavesNoManifest(t *testing.T) {
	for name, fail := range map[string]func(m *metadataclient.MockClient){
		"CreateFile": func(m *metadataclient.MockClient) { m.CreateFileErr = status.Error(codes.Unavailable, "no leader") },
		"CommitFile": func(m *metadataclient.MockClient) { m.CommitFileErr = status.Error(codes.Unavailable, "no leader") },
	} {
		t.Run(name, func(t *testing.T) {
			meta := metadataclient.NewMockClient()
			fail(meta)
			c := newTestClient(t, meta)

			data := bytes.Repeat([]byte("x"), 3*1024)
			_, err := c.UploadReader(context.Background(), bytes.NewReader(data), int64(len(data)), "reader.bin", nil)
			require.Error(t, err)

			assert.Empty(t, manifestFiles(t, c.cfg.ManifestDir), "a failed UploadReader leaves no manifest")
			tmp, err := os.ReadDir(filepath.Join(c.cfg.ManifestDir, ".tmp"))
			require.NoError(t, err)
			assert.Empty(t, tmp, "the temp source file is removed")
		})
	}
}

// Upload, unlike UploadReader, keeps the manifest of a failed upload so
// that ResumeUpload can finish it.
func TestUpload_FailureKeepsManifest(t *testing.T) {
	meta := metadataclient.NewMockClient()
	meta.CommitFileErr = status.Error(codes.Unavailable, "no leader")
	c := newTestClient(t, meta)
	path := filepath.Join(t.TempDir(), "src.bin")
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte("y"), 3*1024), 0o600))

	_, err := c.Upload(context.Background(), path, "src.bin", nil)
	require.Error(t, err)
	assert.Len(t, manifestFiles(t, c.cfg.ManifestDir), 1)
}
