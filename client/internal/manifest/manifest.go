package manifest

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
)

// Version is the manifest format version. Manifests of an older version
// lack the source identity a resume needs and are ignored.
const Version = 2

// ErrNoManifest means no resumable upload matches the request.
var ErrNoManifest = errors.New("manifest: no interrupted upload")

// UploadManifest records the state of an in-progress upload for crash
// recovery and resumption.
type UploadManifest struct {
	Version int    `json:"version"`
	FileID  string `json:"file_id"`
	// Created is set once CreateFile succeeded or answered AlreadyExists
	// for FileID.
	Created  bool   `json:"created"`
	Filename string `json:"filename"`
	// SourcePath (absolute), SourceSize and SourceModTime identify the
	// local file; a resume refuses a source that no longer matches them.
	SourcePath    string    `json:"source_path"`
	SourceSize    int64     `json:"source_size"`
	SourceModTime time.Time `json:"source_mod_time"`
	ChunkSize     int64     `json:"chunk_size"`
	// ChunkIDs lists the chunks in file order.
	ChunkIDs []string `json:"chunk_ids"`
	// ChunkStatus is true for a chunk committed in metadata.
	ChunkStatus map[string]bool `json:"chunk_status"`
	// Pipelines is each chunk's placement from CreateFile; empty when
	// unknown.
	Pipelines map[string][]metadataclient.Node `json:"pipelines"`
	// MinWriteReplicas and ReplicationFactor are the write quorum and
	// replication factor; zero when unknown.
	MinWriteReplicas  int `json:"min_write_replicas"`
	ReplicationFactor int `json:"replication_factor"`
}

// Manager handles manifest lifecycle — create, load, update, delete.
type Manager struct {
	manifestDir string
	mu          sync.Mutex
}

// NewManager creates a Manager that stores manifests in the given directory.
func NewManager(dir string) *Manager {
	return &Manager{manifestDir: dir}
}

// manifestPath returns the file path for a given fileID's manifest.
func (m *Manager) manifestPath(fileID string) string {
	return filepath.Join(m.manifestDir, fileID+".json")
}

// Create writes a new manifest to disk. The manifest directory is created if needed.
func (m *Manager) Create(manifest *UploadManifest) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err := os.MkdirAll(m.manifestDir, 0755); err != nil {
		return fmt.Errorf("manifest: failed to create directory %s: %w", m.manifestDir, err)
	}
	return m.writeLocked(manifest)
}

// Update replaces the stored manifest with manifest.
func (m *Manager) Update(manifest *UploadManifest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.writeLocked(manifest)
}

// Load reads an existing manifest from disk. Returns an error if it doesn't exist.
func (m *Manager) Load(fileID string) (*UploadManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.readLocked(m.manifestPath(fileID))
}

// FindResumable returns the manifest of the interrupted upload of
// sourcePath as filename, the most recently written one if there are
// several. It returns ErrNoManifest when none matches.
func (m *Manager) FindResumable(sourcePath, filename string) (*UploadManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	entries, err := os.ReadDir(m.manifestDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w of %s as %s", ErrNoManifest, sourcePath, filename)
	}
	if err != nil {
		return nil, fmt.Errorf("manifest: failed to list %s: %w", m.manifestDir, err)
	}

	var found *UploadManifest
	var foundAt time.Time
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		manifest, err := m.readLocked(filepath.Join(m.manifestDir, e.Name()))
		if err != nil || manifest.Version < Version ||
			manifest.SourcePath != sourcePath || manifest.Filename != filename {
			continue
		}
		if found == nil || info.ModTime().After(foundAt) {
			found, foundAt = manifest, info.ModTime()
		}
	}
	if found == nil {
		return nil, fmt.Errorf("%w of %s as %s", ErrNoManifest, sourcePath, filename)
	}
	return found, nil
}

// Exists checks whether a manifest file exists for the given fileID.
func (m *Manager) Exists(fileID string) bool {
	path := m.manifestPath(fileID)
	_, err := os.Stat(path)
	return err == nil
}

// MarkChunkDone atomically marks a chunk as completed and persists the manifest.
func (m *Manager) MarkChunkDone(fileID, chunkID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	manifest, err := m.readLocked(m.manifestPath(fileID))
	if err != nil {
		return err
	}
	manifest.ChunkStatus[chunkID] = true
	return m.writeLocked(manifest)
}

// Delete removes the manifest file for a given fileID.
func (m *Manager) Delete(fileID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	path := m.manifestPath(fileID)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("manifest: failed to delete %s: %w", path, err)
	}
	return nil
}

// GetPendingChunks returns the chunk IDs that have not yet been marked done.
func (m *Manager) GetPendingChunks(fileID string) ([]string, error) {
	manifest, err := m.Load(fileID)
	if err != nil {
		return nil, err
	}

	var pending []string
	for chunkID, done := range manifest.ChunkStatus {
		if !done {
			pending = append(pending, chunkID)
		}
	}
	return pending, nil
}

// readLocked parses the manifest at path. Caller must hold m.mu.
func (m *Manager) readLocked(path string) (*UploadManifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("manifest: failed to read %s: %w", path, err)
	}
	var manifest UploadManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("manifest: failed to parse %s: %w", path, err)
	}
	return &manifest, nil
}

// writeLocked persists the manifest atomically: it writes and fsyncs a
// temp file, renames it over the manifest and fsyncs the directory, so a
// crash leaves the old manifest or the new one, never a torn one. Caller
// must hold m.mu.
func (m *Manager) writeLocked(manifest *UploadManifest) error {
	path := m.manifestPath(manifest.FileID)
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("manifest: failed to marshal: %w", err)
	}

	tmp, err := os.CreateTemp(m.manifestDir, manifest.FileID+".*.tmp")
	if err != nil {
		return fmt.Errorf("manifest: failed to create temp file for %s: %w", path, err)
	}
	tmpPath := tmp.Name()
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmpPath, path)
	}
	if err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("manifest: failed to write %s: %w", path, err)
	}
	if err := syncDir(m.manifestDir); err != nil {
		return fmt.Errorf("manifest: failed to sync %s: %w", m.manifestDir, err)
	}
	return nil
}

// syncDir flushes the directory entries (creates, renames) in dir to
// stable storage.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}
