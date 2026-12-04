package dfsclientconfig

import (
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestDefaultConfig_Paths(t *testing.T) {
	cfg := DefaultConfig()

	if cfg.OutputDir != "." {
		t.Errorf("OutputDir: got %q, want %q", cfg.OutputDir, ".")
	}
	if !filepath.IsAbs(cfg.ManifestDir) && !strings.HasSuffix(cfg.ManifestDir, filepath.Join(".dfs", "manifests")) {
		t.Errorf("ManifestDir: got %q, want an absolute path or one ending in .dfs/manifests", cfg.ManifestDir)
	}
}

func TestDefaultConfig_ManifestDirUnderUserCacheDir(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("XDG_CACHE_HOME decides os.UserCacheDir only on Linux")
	}
	cache := t.TempDir()
	t.Setenv("XDG_CACHE_HOME", cache)

	want := filepath.Join(cache, "dfs", "manifests")
	if got := DefaultConfig().ManifestDir; got != want {
		t.Errorf("ManifestDir: got %q, want %q", got, want)
	}
}

func TestDefaultConfig_ManifestDirFallback(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("an empty XDG_CACHE_HOME and HOME fail os.UserCacheDir only on Linux")
	}
	t.Setenv("XDG_CACHE_HOME", "")
	t.Setenv("HOME", "")

	want := filepath.Join(".dfs", "manifests")
	if got := DefaultConfig().ManifestDir; got != want {
		t.Errorf("ManifestDir: got %q, want %q", got, want)
	}
}
