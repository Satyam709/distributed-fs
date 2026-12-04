package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/satyam709/distributed-fs/client/internal/dfsclientconfig"
	"github.com/satyam709/distributed-fs/client/internal/manifest"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/checksum"
)

// --- Test Helpers ---

func testConfig(t *testing.T) *dfsclientconfig.Config {
	t.Helper()
	return &dfsclientconfig.Config{
		ChunkSize:            1024, // 1KB chunks for fast tests
		MaxParallelUploads:   4,
		MaxParallelDownloads: 4,
		ManifestDir:          filepath.Join(t.TempDir(), "manifests"),
		OutputDir:            filepath.Join(t.TempDir(), "downloads"),
		RetryAttempts:        3,
	}
}

// createTestFile creates a file with random data of the given size.
func createTestFile(t *testing.T, size int64) (path string, data []byte) {
	t.Helper()
	dir := t.TempDir()
	path = filepath.Join(dir, "testfile.bin")

	data = make([]byte, size)
	rng := rand.New(rand.NewSource(42)) // deterministic for reproducibility
	rng.Read(data)

	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("failed to write test file: %v", err)
	}
	return path, data
}

// collectProgress returns a thread-safe ProgressCallback that records calls.
type progressRecord struct {
	ChunkIndex int
	Total      int
	Bytes      int64
	Err        error
}

func newProgressCollector() (ProgressCallback, *[]progressRecord) {
	var mu sync.Mutex
	records := &[]progressRecord{}
	cb := func(chunkIndex int, total int, bytes int64, err error) {
		mu.Lock()
		defer mu.Unlock()
		*records = append(*records, progressRecord{
			ChunkIndex: chunkIndex,
			Total:      total,
			Bytes:      bytes,
			Err:        err,
		})
	}
	return cb, records
}

// =======================================================================
// UPLOAD TESTS
// =======================================================================

func TestUpload_HappyPath(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)
	progress, records := newProgressCollector()

	// Create a 3KB file → 3 chunks with 1KB chunk size
	filePath, _ := createTestFile(t, 3*1024)

	result, err := svc.Upload(context.Background(), filePath, "test.bin", progress)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	// Verify result
	if result.ChunksTotal != 3 {
		t.Errorf("ChunksTotal: got %d, want 3", result.ChunksTotal)
	}
	if result.ChunksDone != 3 {
		t.Errorf("ChunksDone: got %d, want 3", result.ChunksDone)
	}
	if result.ChunksFailed != 0 {
		t.Errorf("ChunksFailed: got %d, want 0", result.ChunksFailed)
	}
	if result.FileName != "test.bin" {
		t.Errorf("FileName: got %s, want test.bin", result.FileName)
	}
	if result.TotalSize != 3*1024 {
		t.Errorf("TotalSize: got %d, want %d", result.TotalSize, 3*1024)
	}

	// Verify metadata was called
	if len(mockMeta.CreateFileCalls) != 1 {
		t.Fatalf("CreateFile called %d times, want 1", len(mockMeta.CreateFileCalls))
	}
	if mockMeta.CreateFileCalls[0].FileName != "test.bin" {
		t.Errorf("CreateFile fileName: got %s, want test.bin", mockMeta.CreateFileCalls[0].FileName)
	}
	if len(mockMeta.CreateFileCalls[0].ChunkIDs) != 3 {
		t.Errorf("CreateFile chunkIDs: got %d, want 3", len(mockMeta.CreateFileCalls[0].ChunkIDs))
	}

	// Verify CommitFile was called once
	if len(mockMeta.CommitFileCalls) != 1 {
		t.Errorf("CommitFile called %d times, want 1", len(mockMeta.CommitFileCalls))
	}

	// Verify each chunk went through the pipeline once and was committed
	if len(mockStorage.WriteCalls) != 3 {
		t.Errorf("WriteChunk called %d times, want 3", len(mockStorage.WriteCalls))
	}
	if len(mockMeta.CommitChunkCalls) != 3 {
		t.Errorf("CommitChunk called %d times, want 3", len(mockMeta.CommitChunkCalls))
	}
	// Each commit carries the chunk's file ID, its size and the confirmed
	// chain nodes: the writer commits, never the storage node.
	for _, c := range mockMeta.CommitChunkCalls {
		if !slices.Contains(mockMeta.CreateFileCalls[0].ChunkIDs, c.ChunkID) {
			t.Errorf("CommitChunk for unknown chunk %q", c.ChunkID)
		}
		if c.FileID != result.FileID {
			t.Errorf("CommitChunk %s fileID: got %q, want %q", c.ChunkID, c.FileID, result.FileID)
		}
		if c.Size != 1024 {
			t.Errorf("CommitChunk %s size: got %d, want 1024", c.ChunkID, c.Size)
		}
		if len(c.NodeIDs) != 3 {
			t.Errorf("CommitChunk %s confirmed nodes: got %v, want the 3-node chain", c.ChunkID, c.NodeIDs)
		}
		if len(c.SHA256) != 32 {
			t.Errorf("CommitChunk %s checksum: got %d bytes, want 32", c.ChunkID, len(c.SHA256))
		}
	}

	// Verify data was stored on every node of each 3-node chain
	if len(mockStorage.Chunks) != 9 {
		t.Errorf("stored chunk replicas: got %d, want 9", len(mockStorage.Chunks))
	}

	// Verify progress callbacks fired
	if len(*records) != 3 {
		t.Errorf("progress callbacks: got %d, want 3", len(*records))
	}
	for _, r := range *records {
		if r.Err != nil {
			t.Errorf("progress callback had error: %v", r.Err)
		}
		if r.Total != 3 {
			t.Errorf("progress total: got %d, want 3", r.Total)
		}
	}

	// Verify manifest was cleaned up
	if mgr.Exists(result.FileID) {
		t.Error("manifest should be deleted after successful upload")
	}
}

func TestUpload_EmptyFileUploadsOneEmptyChunk(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	filePath, _ := createTestFile(t, 0) // Empty file

	result, err := svc.Upload(context.Background(), filePath, "empty.bin", nil)
	if err != nil {
		t.Fatalf("Upload of an empty file failed: %v", err)
	}
	if result.ChunksTotal != 1 || result.ChunksDone != 1 || result.TotalSize != 0 {
		t.Errorf("result: got %+v, want one done chunk and size 0", result)
	}

	if len(mockStorage.WriteCalls) != 1 {
		t.Fatalf("WriteChunk called %d times, want 1", len(mockStorage.WriteCalls))
	}
	h := mockStorage.WriteCalls[0].Header
	if h.Size != 0 {
		t.Errorf("header size: got %d, want 0", h.Size)
	}
	if !bytes.Equal(h.SHA256, checksum.Compute(nil)) {
		t.Errorf("header sha256: got %x, want the sha256 of no bytes", h.SHA256)
	}
	if len(mockMeta.CommitChunkCalls) != 1 || mockMeta.CommitChunkCalls[0].Size != 0 {
		t.Errorf("CommitChunk calls: got %+v, want one of size 0", mockMeta.CommitChunkCalls)
	}
	if len(mockMeta.CommitFileCalls) != 1 || mockMeta.CommitFileCalls[0].FileSize != 0 {
		t.Errorf("CommitFile calls: got %+v, want one of size 0", mockMeta.CommitFileCalls)
	}
}

func TestUpload_MetadataCreateFileError(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockMeta.CreateFileErr = errors.New("metadata unavailable")
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	filePath, _ := createTestFile(t, 1024)

	_, err := svc.Upload(context.Background(), filePath, "test.bin", nil)
	if err == nil {
		t.Fatal("expected error when metadata fails, got nil")
	}
}

func TestUpload_PartialFailure_SomeChunksFail(t *testing.T) {
	cfg := testConfig(t)
	cfg.RetryAttempts = 1 // Fail fast for test speed

	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	// Create a 3KB file → 3 chunks
	filePath, _ := createTestFile(t, 3*1024)

	// Every chunk's chain starts at storage-node-1; make it fail every write.
	mockStorage.FailNode["storage-node-1"] = storageclient.FailSpec{
		Code: pb_storage.WriteStatus_WRITE_STATUS_UNREACHABLE, Times: 1000,
	}

	result, err := svc.Upload(context.Background(), filePath, "test.bin", nil)
	if err == nil {
		t.Fatal("expected error when chunks fail, got nil")
	}

	// All chunks should have failed since they all go to the same primary
	if result.ChunksFailed != 3 {
		t.Errorf("ChunksFailed: got %d, want 3", result.ChunksFailed)
	}
	if len(mockMeta.CommitChunkCalls) != 0 {
		t.Errorf("CommitChunk called %d times, want 0", len(mockMeta.CommitChunkCalls))
	}

	// Manifest should still exist (not cleaned up), with no chunk done
	m, err := mgr.Load(result.FileID)
	if err != nil {
		t.Fatalf("manifest should be preserved after failed upload: %v", err)
	}
	for chunkID, done := range m.ChunkStatus {
		if done {
			t.Errorf("chunk %s marked done without a CommitChunk", chunkID)
		}
	}
}

func TestUpload_RetrySuccess(t *testing.T) {
	cfg := testConfig(t)
	cfg.RetryAttempts = 3
	cfg.MaxParallelUploads = 1 // Sequential for predictable ordering

	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	// 1KB file → 1 chunk
	filePath, _ := createTestFile(t, 1024)

	// The primary fails the first write; metadata offers a replacement.
	mockStorage.FailNode["storage-node-1"] = storageclient.FailSpec{
		Code: pb_storage.WriteStatus_WRITE_STATUS_UNREACHABLE, Times: 1,
	}
	mockMeta.ReplacementNodes = []metadataclient.Node{{ID: "storage-node-4", Addr: "storage-node-4:4000"}}

	result, err := svc.Upload(context.Background(), filePath, "retry.bin", nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if result.ChunksDone != 1 {
		t.Errorf("ChunksDone: got %d, want 1", result.ChunksDone)
	}
	if len(mockStorage.WriteCalls) != 2 {
		t.Fatalf("WriteChunk called %d times, want 2", len(mockStorage.WriteCalls))
	}
	if len(mockMeta.CommitChunkCalls) != 1 {
		t.Fatalf("CommitChunk called %d times, want 1", len(mockMeta.CommitChunkCalls))
	}
	want := []string{"storage-node-2", "storage-node-3", "storage-node-4"}
	if got := mockMeta.CommitChunkCalls[0].NodeIDs; !slices.Equal(got, want) {
		t.Errorf("committed nodes: got %v, want %v", got, want)
	}
}

func TestUpload_ContextCancellation(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	filePath, _ := createTestFile(t, 1024)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	_, err := svc.Upload(ctx, filePath, "test.bin", nil)
	// With cancelled context, upload should fail (either during CreateFile or chunk upload)
	// (it may or may not error depending on timing, but it shouldn't panic)
	_ = err
}

func TestUpload_NonExistentFile(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	_, err := svc.Upload(context.Background(), "/nonexistent/path/file.bin", "test.bin", nil)
	if err == nil {
		t.Fatal("expected error for non-existent file, got nil")
	}
}

func TestUpload_LargerFile_MultipleChunks(t *testing.T) {
	cfg := testConfig(t)
	cfg.ChunkSize = 512 // 512B chunks
	cfg.MaxParallelUploads = 2

	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	// 5KB file with 512B chunks → 10 chunks
	filePath, _ := createTestFile(t, 5*1024)

	result, err := svc.Upload(context.Background(), filePath, "large.bin", nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if result.ChunksTotal != 10 {
		t.Errorf("ChunksTotal: got %d, want 10", result.ChunksTotal)
	}
	if result.ChunksDone != 10 {
		t.Errorf("ChunksDone: got %d, want 10", result.ChunksDone)
	}
}

func TestUpload_DataIntegrity(t *testing.T) {
	cfg := testConfig(t)
	cfg.ChunkSize = 1024
	cfg.MaxParallelUploads = 1 // Sequential for easier verification

	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	filePath, originalData := createTestFile(t, 2*1024) // 2KB → 2 chunks

	result, err := svc.Upload(context.Background(), filePath, "integrity.bin", nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	// Verify that stored data matches original file data, on every node
	if len(mockStorage.WriteCalls) != result.ChunksTotal {
		t.Fatalf("WriteChunk called %d times, want %d", len(mockStorage.WriteCalls), result.ChunksTotal)
	}
	var reassembled []byte
	for _, chunkID := range mockMeta.CreateFileCalls[0].ChunkIDs {
		for _, call := range mockStorage.WriteCalls {
			if call.Header.ChunkID != chunkID {
				continue
			}
			first := mockStorage.Chunks[call.Chain[0].Addr+":"+chunkID]
			for _, n := range call.Chain[1:] {
				if !bytes.Equal(mockStorage.Chunks[n.Addr+":"+chunkID], first) {
					t.Errorf("chunk %s differs on %s", chunkID, n.ID)
				}
			}
			reassembled = append(reassembled, first...)
		}
	}

	if !bytes.Equal(reassembled, originalData) {
		t.Error("reassembled data does not match original file data")
	}
}

func TestUpload_ChecksumComputed(t *testing.T) {
	cfg := testConfig(t)
	cfg.ChunkSize = 1024

	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	svc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	filePath, data := createTestFile(t, 1024) // 1 chunk

	_, err := svc.Upload(context.Background(), filePath, "checksum.bin", nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	// Verify the chunk's SHA-256 travels in the header and the commit
	if len(mockStorage.WriteCalls) != 1 {
		t.Fatalf("expected 1 WriteCall, got %d", len(mockStorage.WriteCalls))
	}
	want := checksum.Compute(data)
	if got := mockStorage.WriteCalls[0].Header.SHA256; !bytes.Equal(got, want) {
		t.Errorf("header sha256: got %x, want %x", got, want)
	}
	if len(mockMeta.CommitChunkCalls) != 1 {
		t.Fatalf("expected 1 CommitChunk, got %d", len(mockMeta.CommitChunkCalls))
	}
	if got := mockMeta.CommitChunkCalls[0].SHA256; !bytes.Equal(got, want) {
		t.Errorf("commit checksum: got %x, want %x", got, want)
	}
}

// =======================================================================
// DOWNLOAD TESTS
// =======================================================================

// setupMockFileForDownload configures the mock metadata and storage with
// a file that has the given data split into chunks of chunkSize.
func setupMockFileForDownload(
	t *testing.T,
	mockMeta *metadataclient.MockClient,
	mockStorage *storageclient.MockClient,
	fileName string,
	data []byte,
	chunkSize int64,
) string {
	t.Helper()

	fileID := "dl-file-001"
	totalSize := int64(len(data))

	// Compute chunk count. An empty file is one empty chunk, as uploaded.
	numChunks := int(totalSize / chunkSize)
	if totalSize%chunkSize != 0 || totalSize == 0 {
		numChunks++
	}

	chunkIDs := make([]string, numChunks)
	chunks := make(map[string]metadataclient.ChunkInfo)

	for i := 0; i < numChunks; i++ {
		offset := int64(i) * chunkSize
		end := offset + chunkSize
		if end > totalSize {
			end = totalSize
		}
		chunkData := data[offset:end]
		chunkID := fmt.Sprintf("chunk-%03d", i)
		chunkIDs[i] = chunkID
		chunkChecksum := checksum.Compute(chunkData)

		// Store in mock storage on multiple replicas
		replicas := []string{"node-a:4000", "node-b:4000"}
		for _, addr := range replicas {
			key := addr + ":" + chunkID
			stored := make([]byte, len(chunkData))
			copy(stored, chunkData)
			mockStorage.Chunks[key] = stored
		}

		chunks[chunkID] = metadataclient.ChunkInfo{
			ChunkID:    chunkID,
			FileID:     fileID,
			ChunkIndex: i,
			Size:       int64(len(chunkData)),
			Checksum:   chunkChecksum,
			Replicas:   replicas,
		}
	}

	// Register in mock metadata
	mockMeta.Files[fileID] = &metadataclient.FileInfo{
		FileID:    fileID,
		FileName:  fileName,
		FileSize:  totalSize,
		ChunkSize: chunkSize,
		ChunkIDs:  chunkIDs,
		Status:    "complete",
	}
	mockMeta.Chunks = chunks

	return fileID
}

func TestDownload_HappyPath(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)
	progress, records := newProgressCollector()

	// Setup mock file: 3KB with 1KB chunks
	originalData := make([]byte, 3*1024)
	rng := rand.New(rand.NewSource(99))
	rng.Read(originalData)

	setupMockFileForDownload(t, mockMeta, mockStorage, "test.bin", originalData, 1024)

	outputPath := filepath.Join(t.TempDir(), "downloaded.bin")

	result, err := svc.Download(context.Background(), "test.bin", outputPath, progress)
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	if result.FileName != "test.bin" {
		t.Errorf("FileName: got %s, want test.bin", result.FileName)
	}
	if result.TotalSize != 3*1024 {
		t.Errorf("TotalSize: got %d, want %d", result.TotalSize, 3*1024)
	}

	// Verify downloaded data matches original
	downloadedData, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}
	if !bytes.Equal(downloadedData, originalData) {
		t.Error("downloaded data does not match original")
	}
	info, err := os.Stat(outputPath)
	if err != nil {
		t.Fatalf("failed to stat downloaded file: %v", err)
	}
	if got := info.Mode().Perm(); got != downloadFileMode {
		t.Errorf("downloaded file mode: got %v, want %v", got, os.FileMode(downloadFileMode))
	}

	// Verify progress callbacks
	if len(*records) != 3 {
		t.Errorf("progress callbacks: got %d, want 3", len(*records))
	}
	for _, r := range *records {
		if r.Err != nil {
			t.Errorf("progress callback had error: %v", r.Err)
		}
	}
}

func TestDownload_ReplicaFailover(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)

	originalData := make([]byte, 1024)
	rng := rand.New(rand.NewSource(77))
	rng.Read(originalData)

	setupMockFileForDownload(t, mockMeta, mockStorage, "failover.bin", originalData, 1024)

	// Make node-a fail — should failover to node-b
	mockStorage.FailAddrs["node-a:4000"] = true

	outputPath := filepath.Join(t.TempDir(), "downloaded.bin")
	result, err := svc.Download(context.Background(), "failover.bin", outputPath, nil)
	if err != nil {
		t.Fatalf("Download should succeed via failover, got: %v", err)
	}

	downloadedData, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}
	if !bytes.Equal(downloadedData, originalData) {
		t.Error("downloaded data does not match original after failover")
	}

	// Verify both nodes were tried
	if len(mockStorage.GetCalls) < 2 {
		t.Errorf("expected at least 2 GetCalls (failover), got %d", len(mockStorage.GetCalls))
	}
	_ = result
}

func TestDownload_ChecksumMismatch_TriesDifferentReplica(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)

	originalData := make([]byte, 1024)
	rng := rand.New(rand.NewSource(55))
	rng.Read(originalData)

	setupMockFileForDownload(t, mockMeta, mockStorage, "corrupt.bin", originalData, 1024)

	// Corrupt data on node-a
	for key := range mockStorage.Chunks {
		if len(key) > 10 && key[:len("node-a:4000")] == "node-a:4000" {
			corruptData := make([]byte, len(mockStorage.Chunks[key]))
			copy(corruptData, mockStorage.Chunks[key])
			corruptData[0] ^= 0xFF // Flip bits
			mockStorage.Chunks[key] = corruptData
		}
	}

	outputPath := filepath.Join(t.TempDir(), "downloaded.bin")
	_, err := svc.Download(context.Background(), "corrupt.bin", outputPath, nil)
	if err != nil {
		t.Fatalf("Download should succeed via failover on checksum mismatch, got: %v", err)
	}

	downloadedData, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}
	if !bytes.Equal(downloadedData, originalData) {
		t.Error("downloaded data does not match original after checksum failover")
	}
}

func TestDownload_AllReplicasFail(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)

	originalData := make([]byte, 1024)
	setupMockFileForDownload(t, mockMeta, mockStorage, "alldown.bin", originalData, 1024)

	// Make all replicas fail
	mockStorage.FailAddrs["node-a:4000"] = true
	mockStorage.FailAddrs["node-b:4000"] = true

	outputPath := filepath.Join(t.TempDir(), "downloaded.bin")
	_, err := svc.Download(context.Background(), "alldown.bin", outputPath, nil)
	if err == nil {
		t.Fatal("expected error when all replicas fail, got nil")
	}
}

func TestDownload_FileNotFound(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)

	outputPath := filepath.Join(t.TempDir(), "downloaded.bin")
	_, err := svc.Download(context.Background(), "nonexistent.bin", outputPath, nil)
	if err == nil {
		t.Fatal("expected error for non-existent file, got nil")
	}
}

func TestDownload_LargerFile_MultipleChunks(t *testing.T) {
	cfg := testConfig(t)
	cfg.ChunkSize = 512
	cfg.MaxParallelDownloads = 2

	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)

	// 5KB file → 10 chunks with 512B chunks
	originalData := make([]byte, 5*1024)
	rng := rand.New(rand.NewSource(33))
	rng.Read(originalData)

	setupMockFileForDownload(t, mockMeta, mockStorage, "large.bin", originalData, 512)

	outputPath := filepath.Join(t.TempDir(), "downloaded.bin")
	result, err := svc.Download(context.Background(), "large.bin", outputPath, nil)
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	_ = result

	downloadedData, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}
	if !bytes.Equal(downloadedData, originalData) {
		t.Error("downloaded data does not match original for larger file")
	}
}

func TestDownload_FailureKeepsExistingFile(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)

	setupMockFileForDownload(t, mockMeta, mockStorage, "keep.bin", make([]byte, 3*1024), 1024)
	mockStorage.FailAddrs["node-a:4000"] = true
	mockStorage.FailAddrs["node-b:4000"] = true

	dir := t.TempDir()
	outputPath := filepath.Join(dir, "keep.bin")
	if err := os.WriteFile(outputPath, []byte("old"), 0644); err != nil {
		t.Fatalf("failed to write existing file: %v", err)
	}

	if _, err := svc.Download(context.Background(), "keep.bin", outputPath, nil); err == nil {
		t.Fatal("expected error when all replicas fail, got nil")
	}

	got, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("existing file gone after failed download: %v", err)
	}
	if string(got) != "old" {
		t.Errorf("existing file: got %q, want %q", got, "old")
	}
	temps, err := filepath.Glob(filepath.Join(dir, ".*.dfs-*"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	if len(temps) != 0 {
		t.Errorf("temp files left behind: %v", temps)
	}
}

func TestDownload_EmptyFile(t *testing.T) {
	cfg := testConfig(t)
	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()

	svc := NewDownloadService(cfg, mockMeta, mockStorage)

	setupMockFileForDownload(t, mockMeta, mockStorage, "empty.bin", nil, 1024)

	outputPath := filepath.Join(t.TempDir(), "empty.bin")
	result, err := svc.Download(context.Background(), "empty.bin", outputPath, nil)
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if result.TotalSize != 0 {
		t.Errorf("TotalSize: got %d, want 0", result.TotalSize)
	}

	info, err := os.Stat(outputPath)
	if err != nil {
		t.Fatalf("output file missing: %v", err)
	}
	if info.Size() != 0 {
		t.Errorf("output size: got %d, want 0", info.Size())
	}
}

func TestResolveOutputPath(t *testing.T) {
	existingDir := t.TempDir()

	tests := []struct {
		name      string
		outputDir string
		out       string
		want      string
	}{
		{
			name:      "empty out joins output dir and base name",
			outputDir: "downloads",
			out:       "",
			want:      filepath.Join("downloads", "c.txt"),
		},
		{
			name:      "existing directory gets base name",
			outputDir: "downloads",
			out:       existingDir,
			want:      filepath.Join(existingDir, "c.txt"),
		},
		{
			name:      "file path is used as is",
			outputDir: "downloads",
			out:       filepath.Join(existingDir, "renamed.txt"),
			want:      filepath.Join(existingDir, "renamed.txt"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ResolveOutputPath(tt.outputDir, "a/b/c.txt", tt.out); got != tt.want {
				t.Errorf("ResolveOutputPath(%q, %q, %q): got %q, want %q",
					tt.outputDir, "a/b/c.txt", tt.out, got, tt.want)
			}
		})
	}
}

// =======================================================================
// LIST TESTS
// =======================================================================

func TestListFiles_Empty(t *testing.T) {
	mockMeta := metadataclient.NewMockClient()
	svc := NewListService(mockMeta)

	files, err := svc.ListFiles(context.Background(), "")
	if err != nil {
		t.Fatalf("ListFiles failed: %v", err)
	}
	if len(files) != 0 {
		t.Errorf("expected 0 files, got %d", len(files))
	}
}

func TestListFiles_MultipleFiles(t *testing.T) {
	mockMeta := metadataclient.NewMockClient()

	mockMeta.Files["f1"] = &metadataclient.FileInfo{
		FileID:   "f1",
		FileName: "report.pdf",
		FileSize: 1024,
	}
	mockMeta.Files["f2"] = &metadataclient.FileInfo{
		FileID:   "f2",
		FileName: "data.csv",
		FileSize: 2048,
	}
	mockMeta.Files["f3"] = &metadataclient.FileInfo{
		FileID:   "f3",
		FileName: "report-v2.pdf",
		FileSize: 3072,
	}

	svc := NewListService(mockMeta)

	files, err := svc.ListFiles(context.Background(), "")
	if err != nil {
		t.Fatalf("ListFiles failed: %v", err)
	}
	if len(files) != 3 {
		t.Errorf("expected 3 files, got %d", len(files))
	}
}

func TestListFiles_PrefixFilter(t *testing.T) {
	mockMeta := metadataclient.NewMockClient()

	mockMeta.Files["f1"] = &metadataclient.FileInfo{
		FileID:   "f1",
		FileName: "report.pdf",
		FileSize: 1024,
	}
	mockMeta.Files["f2"] = &metadataclient.FileInfo{
		FileID:   "f2",
		FileName: "data.csv",
		FileSize: 2048,
	}
	mockMeta.Files["f3"] = &metadataclient.FileInfo{
		FileID:   "f3",
		FileName: "report-v2.pdf",
		FileSize: 3072,
	}

	svc := NewListService(mockMeta)

	files, err := svc.ListFiles(context.Background(), "report")
	if err != nil {
		t.Fatalf("ListFiles failed: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("expected 2 files with prefix 'report', got %d", len(files))
	}
	if files[0].FileName != "report-v2.pdf" || files[1].FileName != "report.pdf" {
		t.Errorf("expected files sorted by name, got %q, %q", files[0].FileName, files[1].FileName)
	}
}

func TestListFiles_MetadataError(t *testing.T) {
	mockMeta := metadataclient.NewMockClient()
	mockMeta.ListFilesErr = errors.New("metadata unavailable")

	svc := NewListService(mockMeta)

	_, err := svc.ListFiles(context.Background(), "")
	if err == nil {
		t.Fatal("expected error when metadata fails, got nil")
	}
}

// =======================================================================
// END-TO-END: Upload then Download
// =======================================================================

func TestUploadThenDownload_EndToEnd(t *testing.T) {
	cfg := testConfig(t)
	cfg.ChunkSize = 512

	mockMeta := metadataclient.NewMockClient()
	mockStorage := storageclient.NewMockClient()
	mgr := manifest.NewManager(cfg.ManifestDir)

	uploadSvc := NewUploadService(cfg, mockMeta, mockStorage, mgr)

	// Upload a file
	filePath, originalData := createTestFile(t, 2*1024) // 2KB

	uploadResult, err := uploadSvc.Upload(context.Background(), filePath, "e2e.bin", nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	// Now set up metadata for download by populating chunks from the
	// storage mock's WriteChunk calls
	fileID := ""
	for fid, fi := range mockMeta.Files {
		if fi.FileName == "e2e.bin" {
			fileID = fid
			break
		}
	}
	if fileID == "" {
		t.Fatal("file not found in mock metadata after upload")
	}

	// Populate chunk info in mock metadata from WriteChunk calls
	fi := mockMeta.Files[fileID]
	for i, chunkID := range fi.ChunkIDs {
		// Find the matching WriteCall
		var chunkChecksum []byte
		var replicas []string
		for _, wc := range mockStorage.WriteCalls {
			if wc.Header.ChunkID == chunkID {
				chunkChecksum = wc.Header.SHA256
				for _, n := range wc.Chain {
					replicas = append(replicas, n.Addr)
				}
				break
			}
		}

		chunkSize := cfg.ChunkSize
		if int64(i+1)*cfg.ChunkSize > fi.FileSize {
			chunkSize = fi.FileSize - int64(i)*cfg.ChunkSize
		}

		mockMeta.Chunks[chunkID] = metadataclient.ChunkInfo{
			ChunkID:    chunkID,
			FileID:     fileID,
			ChunkIndex: i,
			Size:       chunkSize,
			Checksum:   chunkChecksum,
			Replicas:   replicas,
		}
	}

	// Download
	downloadSvc := NewDownloadService(cfg, mockMeta, mockStorage)
	outputPath := filepath.Join(t.TempDir(), "e2e-downloaded.bin")

	_, err = downloadSvc.Download(context.Background(), "e2e.bin", outputPath, nil)
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}

	downloadedData, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("failed to read downloaded file: %v", err)
	}

	if !bytes.Equal(downloadedData, originalData) {
		t.Errorf("E2E: downloaded data does not match original. Upload result: %+v", uploadResult)
	}
}
