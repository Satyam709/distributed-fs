//go:build unix

package service

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
)

// downloadMode downloads a 1KB file to outputPath and returns the mode of
// the result.
func downloadMode(t *testing.T, outputPath string) os.FileMode {
	t.Helper()
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	svc := NewDownloadService(testConfig(t), mockMeta, mockStorage)
	setupMockFileForDownload(t, mockMeta, mockStorage, "mode.bin", make([]byte, 1024), 1024)

	if _, err := svc.Download(context.Background(), "mode.bin", outputPath, nil); err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	info, err := os.Stat(outputPath)
	if err != nil {
		t.Fatalf("failed to stat downloaded file: %v", err)
	}
	return info.Mode().Perm()
}

func TestDownload_NewFileHonoursUmask(t *testing.T) {
	const umask = 0o027
	old := syscall.Umask(umask)
	t.Cleanup(func() { syscall.Umask(old) })

	got := downloadMode(t, filepath.Join(t.TempDir(), "new.bin"))
	if want := os.FileMode(0o666 &^ umask); got != want {
		t.Errorf("new file mode: got %v, want %v", got, want)
	}
}

func TestDownload_KeepsExistingFileMode(t *testing.T) {
	outputPath := filepath.Join(t.TempDir(), "existing.bin")
	if err := os.WriteFile(outputPath, []byte("old"), 0o600); err != nil {
		t.Fatalf("failed to write existing file: %v", err)
	}
	if err := os.Chmod(outputPath, 0o600); err != nil {
		t.Fatalf("failed to chmod existing file: %v", err)
	}

	if got := downloadMode(t, outputPath); got != 0o600 {
		t.Errorf("existing file mode: got %v, want %v", got, os.FileMode(0o600))
	}
}
