//go:build integration

package failover

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	testutil "github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/metadata"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcmd "google.golang.org/grpc/metadata"
)

// ---------------------------------------------------------------------------
// Client factory helpers for failover tests.
// ---------------------------------------------------------------------------

// newFailoverClient creates a dfsclient.Client with generous retry budgets
// to survive leader election pauses during failover.
func newFailoverClient(t *testing.T, metaAddrs []string, tmpDir string) *dfsclient.Client {
	t.Helper()
	client, err := dfsclient.New(
		dfsclient.WithMetadataAddrs(metaAddrs...),
		dfsclient.WithChunkSize(64*1024),
		dfsclient.WithMaxParallelUploads(3),
		dfsclient.WithMaxParallelDownloads(3),
		dfsclient.WithManifestDir(filepath.Join(tmpDir, "manifests")),
		dfsclient.WithOutputDir(filepath.Join(tmpDir, "downloads")),
		dfsclient.WithRetryAttempts(10),
	)
	if err != nil {
		t.Fatalf("dfsclient.New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// createTestFile writes deterministic data of the given size and returns
// the file path and data for later verification.
func createTestFile(t *testing.T, dir string, size int64) (path string, data []byte) {
	t.Helper()
	data = make([]byte, size)
	for i := range data {
		data[i] = byte(i % 256)
	}
	path = filepath.Join(dir, "failover-test-file.bin")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write test file: %v", err)
	}
	return path, data
}

// verifyDownload reads the downloaded file and compares with expected data.
func verifyDownload(t *testing.T, outputPath string, expected []byte) {
	t.Helper()
	downloaded, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("read downloaded file: %v", err)
	}
	if !bytes.Equal(downloaded, expected) {
		t.Errorf("downloaded data mismatch: got %d bytes, want %d bytes", len(downloaded), len(expected))
	}
}

// killLeader shuts down the current Raft leader and waits for a new one
// to be elected. Returns the index of the new leader, or -1 if no leader
// could be elected (e.g. quorum lost because too many nodes are down).
func killLeader(t *testing.T, mc *testutil.MultiMetaCluster) int {
	t.Helper()
	leaderIdx := mc.LeaderIndex()
	if leaderIdx < 0 {
		t.Fatal("cluster has no leader to kill")
	}
	t.Logf("killing leader at index %d (grpc=%s)", leaderIdx, mc.Addrs[leaderIdx])
	if err := mc.Apps[leaderIdx].Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown leader: %v", err)
	}
	time.Sleep(6 * time.Second)

	newLeaderIdx := mc.LeaderIndex()
	if newLeaderIdx >= 0 {
		t.Logf("new leader at index %d (grpc=%s)", newLeaderIdx, mc.Addrs[newLeaderIdx])
	} else {
		t.Log("no new leader elected (quorum may be lost)")
	}
	return newLeaderIdx
}

// =======================================================================
// METADATA FAILOVER INTEGRATION TESTS
// =======================================================================

// TestLeaderCrash_FileReadableAfterFailover uploads files, kills the Raft
// leader, then verifies that files remain readable and new uploads succeed.
//
// Expected: Raft elects new leader; client SDK transparently redirects;
// all file metadata (including pre-crash files) is available.
func TestLeaderCrash_FileReadableAfterFailover(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	file1Path, file1Data := createTestFile(t, tmpDir, 1000)
	_, err := client.Upload(context.Background(), file1Path, "pre-crash-1.bin", nil)
	if err != nil {
		t.Fatalf("Upload pre-crash-1: %v", err)
	}

	file2Path, file2Data := createTestFile(t, tmpDir, 2000)
	_, err = client.Upload(context.Background(), file2Path, "pre-crash-2.bin", nil)
	if err != nil {
		t.Fatalf("Upload pre-crash-2: %v", err)
	}

	killLeader(t, fc.MetaCluster)

	file3Path, file3Data := createTestFile(t, tmpDir, 1500)
	_, err = client.Upload(context.Background(), file3Path, "post-crash.bin", nil)
	if err != nil {
		t.Fatalf("Upload post-crash: %v", err)
	}

	files, err := client.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	names := make(map[string]bool, len(files))
	for _, f := range files {
		names[f.FileName] = true
	}
	if !names["pre-crash-1.bin"] {
		t.Error("pre-crash-1.bin missing from listing after failover")
	}
	if !names["pre-crash-2.bin"] {
		t.Error("pre-crash-2.bin missing from listing after failover")
	}
	if !names["post-crash.bin"] {
		t.Error("post-crash.bin missing from listing after failover")
	}

	out1 := filepath.Join(tmpDir, "dl-pre1.bin")
	_, err = client.Download(context.Background(), "pre-crash-1.bin", out1, nil)
	if err != nil {
		t.Fatalf("Download pre-crash-1: %v", err)
	}
	verifyDownload(t, out1, file1Data)

	out2 := filepath.Join(tmpDir, "dl-pre2.bin")
	_, err = client.Download(context.Background(), "pre-crash-2.bin", out2, nil)
	if err != nil {
		t.Fatalf("Download pre-crash-2: %v", err)
	}
	verifyDownload(t, out2, file2Data)

	out3 := filepath.Join(tmpDir, "dl-post.bin")
	_, err = client.Download(context.Background(), "post-crash.bin", out3, nil)
	if err != nil {
		t.Fatalf("Download post-crash: %v", err)
	}
	verifyDownload(t, out3, file3Data)
}

// TestLeaderCrash_MultiChunkDownloadAfterFailover uploads a multi-chunk file,
// kills the leader, then verifies the file downloads correctly on the new leader.
//
// Expected: chunk records with replica storage addresses survive Raft failover.
func TestLeaderCrash_MultiChunkDownloadAfterFailover(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	filePath, originalData := createTestFile(t, tmpDir, 200*1024)
	uploadResult, err := client.Upload(context.Background(), filePath, "multi-chunk.bin", nil)
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	t.Logf("Uploaded %d chunks", uploadResult.ChunksDone)

	killLeader(t, fc.MetaCluster)

	outputPath := filepath.Join(tmpDir, "dl-multi.bin")
	_, err = client.Download(context.Background(), "multi-chunk.bin", outputPath, nil)
	if err != nil {
		t.Fatalf("Download after failover: %v", err)
	}
	verifyDownload(t, outputPath, originalData)
}

// TestFollowerCrash_ClusterSurvives kills a follower (non-leader) and verifies
// the cluster continues serving without leader change or data loss.
//
// Expected: leader unchanged; upload/download/list succeed.
func TestFollowerCrash_ClusterSurvives(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	leaderIdx := fc.MetaCluster.LeaderIndex()
	if leaderIdx < 0 {
		t.Fatal("cluster has no leader")
	}
	followers := fc.MetaCluster.FollowerIndices()
	if len(followers) == 0 {
		t.Fatal("no followers to kill")
	}
	followerIdx := followers[0]

	file1Path, file1Data := createTestFile(t, tmpDir, 500)
	_, err := client.Upload(context.Background(), file1Path, "pre-follower-crash.bin", nil)
	if err != nil {
		t.Fatalf("Upload pre-crash: %v", err)
	}

	t.Logf("killing follower at index %d (grpc=%s)", followerIdx, fc.MetaCluster.Addrs[followerIdx])
	if err := fc.MetaCluster.Apps[followerIdx].Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown follower: %v", err)
	}
	time.Sleep(1 * time.Second)

	newLeaderIdx := fc.MetaCluster.LeaderIndex()
	if newLeaderIdx != leaderIdx {
		t.Errorf("leader changed after follower death: was %d, now %d", leaderIdx, newLeaderIdx)
	}

	file2Path, file2Data := createTestFile(t, tmpDir, 1000)
	_, err = client.Upload(context.Background(), file2Path, "post-follower-crash.bin", nil)
	if err != nil {
		t.Fatalf("Upload post-crash: %v", err)
	}

	out1 := filepath.Join(tmpDir, "dl-pre.bin")
	_, err = client.Download(context.Background(), "pre-follower-crash.bin", out1, nil)
	if err != nil {
		t.Fatalf("Download pre-crash: %v", err)
	}
	verifyDownload(t, out1, file1Data)

	out2 := filepath.Join(tmpDir, "dl-post.bin")
	_, err = client.Download(context.Background(), "post-follower-crash.bin", out2, nil)
	if err != nil {
		t.Fatalf("Download post-crash: %v", err)
	}
	verifyDownload(t, out2, file2Data)
}

// TestLeadershipTransfers_SuccessiveCrashes kills two leaders in sequence.
// First crash: cluster has 2 remaining nodes → new leader elected, operations
// continue. Second crash: only 1 node remains → quorum lost, operations fail.
//
// Expected: one leader crash is survivable; two crashes in a 3-node cluster
// lose quorum and operations return errors.
func TestLeadershipTransfers_SuccessiveCrashes(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	file1Path, _ := createTestFile(t, tmpDir, 500)
	_, err := client.Upload(context.Background(), file1Path, "first-gen.bin", nil)
	if err != nil {
		t.Fatalf("Upload first-gen: %v", err)
	}

	// First leader crash — 2 nodes remain, quorum intact.
	firstNewLeader := killLeader(t, fc.MetaCluster)
	if firstNewLeader < 0 {
		t.Fatal("no new leader elected after first crash (expected 2/3 quorum)")
	}

	file2Path, _ := createTestFile(t, tmpDir, 1000)
	_, err = client.Upload(context.Background(), file2Path, "second-gen.bin", nil)
	if err != nil {
		t.Fatalf("Upload second-gen: %v", err)
	}

	files, err := client.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List after first failover: %v", err)
	}
	if len(files) < 2 {
		t.Errorf("expected >=2 files after first failover, got %d", len(files))
	}

	// Second leader crash — only 1 node remains, quorum lost.
	secondResult := killLeader(t, fc.MetaCluster)
	if secondResult >= 0 {
		t.Log("new leader was elected after second crash (unexpected with 1/3 nodes)")
	}

	// Operations should fail due to lost quorum.
	shortCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_, uploadErr := client.Upload(shortCtx, file2Path, "third-gen.bin", nil)
	if uploadErr == nil {
		t.Error("expected upload to fail after quorum lost, got nil")
	} else {
		t.Logf("Upload correctly failed after quorum lost: %v", uploadErr)
	}

	// With only 1 node remaining, the leader steps down and all metadata
	// operations (reads too) fail because no leader can be elected.
	shortCtx2, cancel2 := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel2()
	_, listErr := client.List(shortCtx2, "")
	if listErr == nil {
		t.Error("expected List to fail after quorum lost, got nil")
	} else {
		t.Logf("List correctly failed after quorum lost: %v", listErr)
	}
}

// TestAllMetaNodesCrash_OperationsFail kills all three metadata nodes and
// verifies that operations fail gracefully with expected errors rather than
// panicking or hanging indefinitely.
//
// Expected: ListFiles and Download return non-nil errors.
func TestAllMetaNodesCrash_OperationsFail(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	filePath, _ := createTestFile(t, tmpDir, 500)
	uploadResult, err := client.Upload(context.Background(), filePath, "survivor.bin", nil)
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	t.Logf("uploaded file %s", uploadResult.FileID)

	for i, app := range fc.MetaCluster.Apps {
		t.Logf("shutting down metadata node %d", i)
		if err := app.Shutdown(context.Background()); err != nil {
			t.Logf("shutdown meta node %d returned: %v", i, err)
		}
	}
	time.Sleep(500 * time.Millisecond)

	// Use a raw gRPC connection (no leader-aware retry) so the call fails
	// immediately with Unavailable instead of looping through retries.
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	rawConn, err := grpc.NewClient(fc.MetaAddrs()[0], opts...)
	if err != nil {
		t.Fatalf("raw dial: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	rawClient := pb_meta.NewMetadataServiceClient(rawConn)

	shortCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, listErr := rawClient.ListFiles(shortCtx, &pb_meta.ListFilesRequest{})
	if listErr == nil {
		t.Error("ListFiles should fail when all metadata nodes are down")
	} else {
		t.Logf("ListFiles correctly failed: %v", listErr)
	}

	shortCtx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	_, getErr := rawClient.GetFile(shortCtx2, &pb_meta.GetFileRequest{FileId: uploadResult.FileID})
	if getErr == nil {
		t.Error("GetFile should fail when all metadata nodes are down")
	} else {
		t.Logf("GetFile correctly failed: %v", getErr)
	}

	// Client SDK operations (with retry + backoff) should also fail.
	ctx, cancel3 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel3()
	_, sdkErr := client.List(ctx, "")
	if sdkErr == nil {
		t.Error("SDK ListFiles should fail when all metadata nodes are down")
	} else {
		t.Logf("SDK ListFiles correctly failed: %v", sdkErr)
	}
}

// TestLeaderCrash_ChunkLocationsSurvive verifies that GetFile and
// GetChunkLocations return valid replica addresses after a leader failover.
//
// Expected: chunk replica addresses (storage node gRPC endpoints) are
// persisted via Raft and resolved correctly by the new leader.
func TestLeaderCrash_ChunkLocationsSurvive(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	filePath, _ := createTestFile(t, tmpDir, 200*1024)
	uploadResult, err := client.Upload(context.Background(), filePath, "chunk-locations.bin", nil)
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	t.Logf("uploaded file %s with %d chunks", uploadResult.FileID, uploadResult.ChunksTotal)

	// Kill the leader and wait for election.
	newLeaderIdx := killLeader(t, fc.MetaCluster)
	if newLeaderIdx < 0 {
		t.Fatal("no leader elected after crash")
	}

	// Use raw gRPC client to the new leader for fine-grained metadata inspection.
	newLeaderClient := fc.MetaCluster.Clients[newLeaderIdx]
	ctx := context.Background()

	getFileResp, err := newLeaderClient.GetFile(ctx, &pb_meta.GetFileRequest{FileId: uploadResult.FileID})
	if err != nil {
		t.Fatalf("GetFile on new leader: %v", err)
	}
	if getFileResp.GetFile() == nil {
		t.Fatal("GetFile returned nil file")
	}
	if getFileResp.GetFile().GetFileId() != uploadResult.FileID {
		t.Errorf("file ID mismatch: got %q, want %q", getFileResp.GetFile().GetFileId(), uploadResult.FileID)
	}
	if len(getFileResp.GetChunks()) == 0 {
		t.Fatal("file should have chunks after failover")
	}

	for _, chunk := range getFileResp.GetChunks() {
		chunkID := chunk.GetChunkId()
		if len(chunk.GetReplicas()) == 0 {
			t.Errorf("chunk %s has no replica addresses after failover", chunkID)
		} else {
			t.Logf("chunk %s replicas: %v", chunkID, chunk.GetReplicas())
		}

		locResp, err := newLeaderClient.GetChunkLocations(ctx, &pb_meta.GetChunkLocationsRequest{
			ChunkId: chunkID,
		})
		if err != nil {
			t.Errorf("GetChunkLocations for chunk %s failed on new leader: %v", chunkID, err)
			continue
		}
		if len(locResp.GetNodes()) == 0 {
			t.Errorf("chunk %s has no live nodes after failover", chunkID)
		} else {
			t.Logf("chunk %s live nodes: %v", chunkID, locResp.GetNodes())
		}

		// Verify replica addresses are legitimate storage node addresses.
		for _, node := range locResp.GetNodes() {
			assert.NotEmpty(t, node.GetAddress(), "node address should not be empty")
		}
	}

	// Verify we can still download through the SDK.
	outputPath := filepath.Join(tmpDir, "dl-chunks.bin")
	_, err = client.Download(context.Background(), "chunk-locations.bin", outputPath, nil)
	if err != nil {
		t.Fatalf("Download after failover: %v", err)
	}
}

// TestLeaderCrash_ListFilesOnNewLeader verifies that ListFiles works on the new
// leader after failover and returns consistent results.
//
// Expected: files uploaded before and after the crash are all listed.
func TestLeaderCrash_ListFilesOnNewLeader(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	names := []string{"alpha.bin", "beta.bin", "gamma.bin"}
	for _, name := range names {
		path, _ := createTestFile(t, tmpDir, 256)
		_, err := client.Upload(context.Background(), path, name, nil)
		if err != nil {
			t.Fatalf("Upload %s: %v", name, err)
		}
	}

	killLeader(t, fc.MetaCluster)

	deltaPath, _ := createTestFile(t, tmpDir, 256)
	_, err := client.Upload(context.Background(), deltaPath, "delta.bin", nil)
	if err != nil {
		t.Fatalf("Upload delta: %v", err)
	}

	files, err := client.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List after failover: %v", err)
	}
	if len(files) != 4 {
		t.Errorf("ListFiles: got %d files, want 4", len(files))
	}

	seen := make(map[string]bool)
	for _, f := range files {
		seen[f.FileName] = true
	}
	for _, name := range append(names, "delta.bin") {
		if !seen[name] {
			t.Errorf("file %q not found in listing after failover", name)
		}
	}
}

// TestLeaderCrash_DeleteAfterFailover uploads a file, kills the leader, then
// deletes the file and verifies it is no longer listed.
//
// Expected: delete operations proposed through the new leader take effect.
func TestLeaderCrash_DeleteAfterFailover(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	filePath, _ := createTestFile(t, tmpDir, 512)
	uploadResult, err := client.Upload(context.Background(), filePath, "to-delete.bin", nil)
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}

	killLeader(t, fc.MetaCluster)

	if err := client.Delete(context.Background(), uploadResult.FileID); err != nil {
		t.Fatalf("Delete after failover: %v", err)
	}

	files, err := client.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List after delete: %v", err)
	}
	for _, f := range files {
		if f.FileName == "to-delete.bin" {
			if f.Status != "deleted" {
				t.Errorf("file status after delete: got %q, want %q", f.Status, "deleted")
			}
			return
		}
	}
	// File may be fully removed from the listing — that's acceptable.
	t.Log("deleted file no longer appears in listing")
}

// TestLeaderCrash_UploadAndListConsistency uploads several files, kills the
// leader, uploads more, then verifies that pre- and post-crash files coexist
// consistently in the listing across multiple list calls.
//
// Expected: all files appear in every list call.
func TestLeaderCrash_UploadAndListConsistency(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	preNames := []string{"pre-a.bin", "pre-b.bin", "pre-c.bin"}
	for _, name := range preNames {
		path, _ := createTestFile(t, tmpDir, 128)
		_, err := client.Upload(context.Background(), path, name, nil)
		if err != nil {
			t.Fatalf("Upload %s: %v", name, err)
		}
	}

	killLeader(t, fc.MetaCluster)

	postNames := []string{"post-d.bin", "post-e.bin"}
	for _, name := range postNames {
		path, _ := createTestFile(t, tmpDir, 128)
		_, err := client.Upload(context.Background(), path, name, nil)
		if err != nil {
			t.Fatalf("Upload %s: %v", name, err)
		}
	}

	allNames := append(preNames, postNames...)
	for attempt := range 3 {
		files, err := client.List(context.Background(), "")
		if err != nil {
			t.Fatalf("List attempt %d: %v", attempt, err)
		}
		if len(files) != len(allNames) {
			t.Errorf("List attempt %d: got %d files, want %d", attempt, len(files), len(allNames))
		}
		seen := make(map[string]bool)
		for _, f := range files {
			seen[f.FileName] = true
		}
		for _, name := range allNames {
			if !seen[name] {
				t.Errorf("attempt %d: file %q missing from listing", attempt, name)
			}
		}
	}
}

// TestFollowerCrash_MultipleFollowers sequentially kills both followers.
// After the first follower death the cluster has 2/3 nodes (quorum intact).
// After the second follower death only the leader remains (quorum lost).
//
// Expected: first follower crash is survivable; second causes quorum loss.
func TestFollowerCrash_MultipleFollowers(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullCluster(t, 3, 3)
	defer fc.Shutdown()

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)

	leaderIdx := fc.MetaCluster.LeaderIndex()
	if leaderIdx < 0 {
		t.Fatal("cluster has no leader")
	}
	followers := fc.MetaCluster.FollowerIndices()
	if len(followers) < 2 {
		t.Fatal("need at least 2 followers")
	}

	filePath, _ := createTestFile(t, tmpDir, 500)
	_, err := client.Upload(context.Background(), filePath, "original.bin", nil)
	if err != nil {
		t.Fatalf("Upload original: %v", err)
	}

	// Kill first follower — 2 nodes remain, quorum intact.
	followerA := followers[0]
	t.Logf("killing follower A (index %d)", followerA)
	if err := fc.MetaCluster.Apps[followerA].Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown follower %d: %v", followerA, err)
	}
	time.Sleep(1 * time.Second)

	if got := fc.MetaCluster.LeaderIndex(); got != leaderIdx {
		t.Errorf("leader changed after first follower death: was %d, now %d", leaderIdx, got)
	}

	// Upload still works with 2/3 nodes.
	file2Path, _ := createTestFile(t, tmpDir, 1000)
	_, err = client.Upload(context.Background(), file2Path, "after-one-failure.bin", nil)
	if err != nil {
		t.Fatalf("Upload after one failure: %v", err)
	}

	// Kill second follower — only leader remains, quorum lost.
	followerB := followers[1]
	t.Logf("killing follower B (index %d)", followerB)
	if err := fc.MetaCluster.Apps[followerB].Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown follower %d: %v", followerB, err)
	}
	time.Sleep(2 * time.Second)

	// Upload should fail — no quorum.
	shortCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	file3Path, _ := createTestFile(t, tmpDir, 100)
	_, uploadErr := client.Upload(shortCtx, file3Path, "after-two-failures.bin", nil)
	if uploadErr == nil {
		t.Error("expected upload to fail after quorum lost, got nil")
	} else {
		t.Logf("Upload correctly failed after quorum lost: %v", uploadErr)
	}

	// With only 1 node remaining, the leader steps down and all metadata
	// operations fail because no leader can be elected.
	listCtx, listCancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer listCancel()
	_, listErr := client.List(listCtx, "")
	if listErr == nil {
		t.Error("expected List to fail after quorum lost, got nil")
	} else {
		t.Logf("List correctly failed after quorum lost: %v", listErr)
	}
}

// TestRedirectTrailer_UsesAdvertisedAddrs starts a 3-node cluster whose Raft
// and gRPC listeners bind to 0.0.0.0 while Raft advertises 127.0.0.1. A
// follower's redirect trailer must carry the leader's advertised gRPC
// address, not whatever the bind address happens to be.
func TestRedirectTrailer_UsesAdvertisedAddrs(t *testing.T) {
	t.Parallel()

	const n = 3
	type nodeAddrs struct{ bind, advertise string }
	raftAddrs := make([]nodeAddrs, n)
	ids := make([]string, n)
	for i := range n {
		ids[i] = fmt.Sprintf("redir-%d", i+1)
		hostPort := testutil.NextRaftAddr() // 127.0.0.1:<port>
		_, port, err := net.SplitHostPort(hostPort)
		if err != nil {
			t.Fatalf("split %q: %v", hostPort, err)
		}
		raftAddrs[i] = nodeAddrs{bind: "0.0.0.0:" + port, advertise: "127.0.0.1:" + port}
	}

	// The bootstrap node (index 0) is built last so that its PeerAddrs,
	// the cluster's initial configuration, hold the final addresses of
	// its peers: testutil.NewMetadataApp moves a node to a fresh port if
	// its raft port was taken in the meantime.
	apps := make([]*metadata.MetadataApp, n)
	for i := n - 1; i >= 0; i-- {
		peers := map[string]string{}
		for j := range n {
			if j != i {
				peers[ids[j]] = raftAddrs[j].advertise
			}
		}
		app, err := testutil.NewMetadataApp(metadata.NodeConfig{
			NodeID:            ids[i],
			GRPCAddr:          "0.0.0.0:0",
			RaftAddr:          raftAddrs[i].bind,
			RaftAdvertise:     raftAddrs[i].advertise,
			RaftDir:           t.TempDir(),
			PeerAddrs:         peers,
			Bootstrap:         i == 0,
			ReplicationFactor: 3,
			MinWriteReplicas:  metadata.DefaultMinWriteReplicas,
			SuspectTimeout:    10 * time.Second,
			DeadTimeout:       30 * time.Second,
			WatcherInterval:   5 * time.Second,
			HeartbeatTimeout:  1 * time.Second,
			ElectionTimeout:   3 * time.Second,
			SnapshotInterval:  120 * time.Second,
			SnapshotThreshold: 8192,
			SnapshotRetain:    1,

			RepairTickInterval:   metadata.DefaultRepairTickInterval,
			RepairJobTimeout:     metadata.DefaultRepairJobTimeout,
			MaxRepairAttempts:    metadata.DefaultMaxRepairAttempts,
			RepairRescanInterval: metadata.DefaultRepairRescanInterval,
			DoneJobRetention:     metadata.DefaultDoneJobRetention,

			UploadLeaseTTL:   metadata.DefaultUploadLeaseTTL,
			GCInterval:       metadata.DefaultGCInterval,
			DeleteBatchLimit: metadata.DefaultDeleteBatchLimit,
		})
		if err != nil {
			t.Fatalf("NewMetadataApp %d: %v", i, err)
		}
		raftAddrs[i] = nodeAddrs{bind: app.Config.RaftAddr, advertise: app.Config.RaftAdvertise}
		apps[i] = app
	}
	defer func() {
		for _, a := range apps {
			_ = a.Shutdown(context.Background())
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Run concurrently: Run waits briefly for a leader, which needs quorum.
	runErrs := make(chan error, n)
	for i, a := range apps {
		go func() {
			if err := a.Run(ctx); err != nil {
				runErrs <- fmt.Errorf("Run %d: %w", i, err)
				return
			}
			runErrs <- nil
		}()
	}
	for range n {
		if err := <-runErrs; err != nil {
			t.Fatal(err)
		}
	}

	// Wait for a leader and for every node to agree on who it is.
	leaderIdx := -1
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		leaderIdx = -1
		agree := true
		for i, a := range apps {
			lr := a.LeaderRaftAddr()
			if lr == "" {
				agree = false
				break
			}
			if lr == a.Config.RaftAdvertiseAddr() {
				leaderIdx = i
			}
		}
		if agree && leaderIdx >= 0 {
			break
		}
		leaderIdx = -1
		time.Sleep(200 * time.Millisecond)
	}
	if leaderIdx < 0 {
		t.Fatal("no leader elected within 30s")
	}
	followerIdx := (leaderIdx + 1) % n
	wantAddr := apps[leaderIdx].AdvertisedGRPCAddr()

	// Dial the follower via loopback on its bound port.
	_, fport, err := net.SplitHostPort(apps[followerIdx].BoundGRPCAddr())
	if err != nil {
		t.Fatalf("split follower addr: %v", err)
	}
	conn, err := grpc.NewClient("127.0.0.1:"+fport, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial follower: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := pb_meta.NewMetadataServiceClient(conn)

	// The leader registers itself in the FSM asynchronously; poll until the
	// follower has replicated the registration and emits the trailer.
	var got string
	for time.Now().Before(deadline) {
		var trailer grpcmd.MD
		callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err = client.ListFiles(callCtx, &pb_meta.ListFilesRequest{}, grpc.Trailer(&trailer))
		callCancel()
		if vals := trailer.Get("x-leader-grpc-addr"); len(vals) > 0 {
			got = vals[0]
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if got == "" {
		t.Fatalf("follower never returned x-leader-grpc-addr trailer (last err: %v)", err)
	}
	if got != wantAddr {
		t.Fatalf("x-leader-grpc-addr = %q, want leader's advertised %q", got, wantAddr)
	}
}

// TestLeaderFailover_NoFalseNodeDeath kills the metadata leader while every
// storage node is healthy. The new leader must not hold the election gap
// against the storage nodes: for longer than the dead timeout after it takes
// over, every storage node stays alive and every chunk keeps its 3 replicas.
func TestLeaderFailover_NoFalseNodeDeath(t *testing.T) {
	t.Parallel()

	fc := testutil.StartFullClusterWith(t, 3, 3, testutil.FullClusterOptions{
		Meta:    []testutil.MetaOption{testutil.FastLiveness},
		Storage: []testutil.StorageOption{testutil.FastStorage},
	})
	defer fc.Shutdown()
	mc := fc.MetaCluster

	tmpDir := t.TempDir()
	client := newFailoverClient(t, fc.MetaAddrs(), tmpDir)
	filePath, _ := createTestFile(t, tmpDir, 3*64*1024) // 3 chunks of 64 KiB
	result, err := client.Upload(context.Background(), filePath, "no-false-death.bin", nil)
	require.NoError(t, err)
	require.Equal(t, 3, result.ChunksTotal)

	oldLeader := mc.LeaderIndex()
	require.GreaterOrEqual(t, oldLeader, 0)
	chunks, err := mc.Apps[oldLeader].FSM.GetFileChunks(result.FileID)
	require.NoError(t, err)
	require.Len(t, chunks, 3)
	// healthy reports why f does not show every storage node alive and
	// every chunk with 3 replicas on alive nodes, or nil if it does.
	healthy := func(f *fsm.MetadataFSM) error {
		for _, n := range fc.StorageNodes {
			node, err := f.GetNode(n.GetNodeID())
			if err != nil {
				return err
			}
			if node.Status != fsm.NodeStatusAlive {
				return fmt.Errorf("storage node %s is %s", node.NodeID, node.Status)
			}
		}
		for _, ck := range chunks {
			v, err := f.ReplicaView(ck.ChunkID)
			if err != nil {
				return err
			}
			if len(v.Replicas) != 3 || v.Alive != 3 {
				return fmt.Errorf("chunk %s has replicas %v (%d alive)", ck.ChunkID, v.Replicas, v.Alive)
			}
		}
		return nil
	}
	require.Eventually(t, func() bool { return healthy(mc.Apps[oldLeader].FSM) == nil },
		10*time.Second, 100*time.Millisecond, "cluster never became healthy before the failover")

	t.Logf("killing leader at index %d", oldLeader)
	require.NoError(t, mc.Apps[oldLeader].Shutdown(context.Background()))
	newLeader := -1
	require.Eventually(t, func() bool {
		for i, app := range mc.Apps {
			if i != oldLeader && app.LeaderRaftAddr() == app.Config.RaftAdvertiseAddr() {
				newLeader = i
				return true
			}
		}
		return false
	}, 30*time.Second, 50*time.Millisecond, "no new leader elected")
	t.Logf("new leader at index %d", newLeader)

	// Watch the new leader's FSM for longer than the dead timeout (3s).
	leaderFSM := mc.Apps[newLeader].FSM
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		require.NoError(t, healthy(leaderFSM), "after the failover")
	}
}
