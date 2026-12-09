//go:build integration

package meta_storage

import (
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	"github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// Pipeline tests run their own clusters: 1 metadata node and 3 or 4
// storage nodes, with replication factor 3 and write quorum W = 2.
const (
	pipelineRF = 3
	pipelineW  = 2
	// pipelineChunkSize is 4 WriteChunk packets of 64 KiB, so an injected
	// failure after one or two packets is mid-stream.
	pipelineChunkSize = 256 * 1024
	// mib64 is the capacity unit that orders placement in the node
	// replacement test.
	mib64 = 64 << 20
)

// startPipelineCluster starts 1 metadata node (RF 3, W 2) and numStorage
// storage nodes adjusted by opts, and waits until every storage node is
// live in the FSM. The cluster is shut down when the test ends.
func startPipelineCluster(t *testing.T, numStorage int, opts ...testutil.StorageOption) *testutil.TestCluster {
	t.Helper()
	cfg := testutil.BuildMetaConfig("meta-pipeline-1", testutil.NextRaftAddr(), t.TempDir(), true, pipelineRF,
		3*time.Second, 6*time.Second, 1*time.Second)
	require.Equal(t, pipelineW, cfg.MinWriteReplicas, "test clusters run with the default write quorum")
	c := testutil.StartTestClusterWith(t, numStorage, cfg, opts...)
	t.Cleanup(c.Shutdown)

	require.Eventually(t, func() bool {
		live, err := c.MetaApp.FSM.GetLiveNodes()
		return err == nil && len(live) == numStorage
	}, 10*time.Second, 50*time.Millisecond, "every storage node must register")
	return c
}

// newPipelineClient returns an SDK client of c with pipelineChunkSize
// chunks, adjusted by opts.
func newPipelineClient(t *testing.T, c *testutil.TestCluster, opts ...dfsclient.Option) *dfsclient.Client {
	t.Helper()
	dir := t.TempDir()
	downloads := filepath.Join(dir, "downloads")
	require.NoError(t, os.MkdirAll(downloads, 0o755))
	base := []dfsclient.Option{
		dfsclient.WithMetadataAddrs(c.MetaAddr),
		dfsclient.WithChunkSize(pipelineChunkSize),
		dfsclient.WithManifestDir(filepath.Join(dir, "manifests")),
		dfsclient.WithOutputDir(downloads),
		dfsclient.WithRetryAttempts(3),
	}
	client, err := dfsclient.New(append(base, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// writeSourceFile writes size bytes derived from seed to a new file and
// returns its path and content.
func writeSourceFile(t *testing.T, seed string, size int) (string, []byte) {
	t.Helper()
	data := make([]byte, size)
	h := sha256.Sum256([]byte(seed))
	for i := range data {
		data[i] = h[i%len(h)] ^ byte(i/len(h))
	}
	path := filepath.Join(t.TempDir(), seed+".bin")
	require.NoError(t, os.WriteFile(path, data, 0o644))
	return path, data
}

// downloadSHA downloads name and returns the SHA-256 and size of the bytes
// written.
func downloadSHA(t *testing.T, ctx context.Context, client *dfsclient.Client, name string) ([32]byte, int) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "downloaded-"+name)
	_, err := client.Download(ctx, name, out, nil)
	require.NoError(t, err, "download %s", name)
	got, err := os.ReadFile(out)
	require.NoError(t, err)
	return sha256.Sum256(got), len(got)
}

// fileChunks returns the FSM records of the chunks of file name, in order.
func fileChunks(t *testing.T, c *testutil.TestCluster, name string) []*fsm.ChunkRecord {
	t.Helper()
	f, err := c.MetaApp.FSM.GetFileByName(name)
	require.NoError(t, err, "file %s", name)
	chunks, err := c.MetaApp.FSM.GetFileChunks(f.FileID)
	require.NoError(t, err)
	return chunks
}

// nodeIndex maps the storage node IDs of c to their indexes.
func nodeIndex(c *testutil.TestCluster) map[string]int {
	idx := make(map[string]int, len(c.StorageNodes))
	for i := range c.StorageNodes {
		idx[c.NodeID(i)] = i
	}
	return idx
}

// requireReplicasVerify checks that every replica the FSM lists for ck
// holds it with the FSM's checksum and size.
func requireReplicasVerify(t *testing.T, c *testutil.TestCluster, ck *fsm.ChunkRecord) {
	t.Helper()
	idx := nodeIndex(c)
	for _, id := range ck.Replicas {
		i, ok := idx[id]
		require.True(t, ok, "chunk %s: replica on unknown node %s", ck.ChunkID, id)
		sum, err := c.Store(i).Verify(ck.ChunkID)
		require.NoError(t, err, "chunk %s on %s: Verify", ck.ChunkID, id)
		assert.Equal(t, ck.Checksum, sum, "chunk %s on %s: stored checksum", ck.ChunkID, id)
		meta, err := c.Store(i).Meta(ck.ChunkID)
		require.NoError(t, err, "chunk %s on %s: Meta", ck.ChunkID, id)
		assert.Equal(t, ck.Size, meta.Size, "chunk %s on %s: stored size", ck.ChunkID, id)
	}
}

// TestUploadAck_ChunksVerifiedOnAtLeastW proves the upload acknowledgement
// guarantee: once Upload returns, every chunk is committed in the FSM on at
// least W nodes, and each of those nodes holds the chunk with the FSM's
// checksum and size.
func TestUploadAck_ChunksVerifiedOnAtLeastW(t *testing.T) {
	c := startPipelineCluster(t, 3)
	client := newPipelineClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const name = "ack-five-chunks.bin"
	path, data := writeSourceFile(t, "ack-five-chunks", 4*pipelineChunkSize+12345) // 5 chunks
	res, err := client.Upload(ctx, path, name, nil)
	require.NoError(t, err)
	require.Equal(t, 5, res.ChunksTotal)

	chunks := fileChunks(t, c, name)
	require.Len(t, chunks, 5)
	for _, ck := range chunks {
		assert.Equal(t, fsm.ChunkStatusComplete, ck.Status, "chunk %s", ck.ChunkID)
		require.GreaterOrEqual(t, len(ck.Replicas), pipelineW, "chunk %s: replicas %v", ck.ChunkID, ck.Replicas)
		requireReplicasVerify(t, c, ck)
	}

	got, n := downloadSHA(t, ctx, client, name)
	assert.Equal(t, len(data), n)
	assert.Equal(t, sha256.Sum256(data), got, "downloaded content")
}

// TestPipeline_MidStreamFailure_ReplacesNode breaks the middle node of the
// chain mid-chunk. The client blames it, gets a replacement from
// ReplacePipelineNode and rewrites the chunk with a higher generation, so
// the chunk lands on the two healthy chain nodes and the replacement.
func TestPipeline_MidStreamFailure_ReplacesNode(t *testing.T) {
	// Capacities 4, 3, 2, 1 x 64 MiB: placement prefers free space, so the
	// chain is [0, 1, 2] and node 3 is the replacement.
	opts := []testutil.StorageOption{
		testutil.ForStorageNode(1, testutil.WithStorageServerOptions(grpc.StreamInterceptor(testutil.FailWriteChunkOnce(2)))),
	}
	for i := range 4 {
		opts = append(opts, testutil.ForStorageNode(i, testutil.WithStorageCapacity(uint64(4-i)*mib64)))
	}
	c := startPipelineCluster(t, 4, opts...)
	requireFreeSpaceOrder(t, c)

	client := newPipelineClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const name = "mid-stream-failure.bin"
	path, data := writeSourceFile(t, "mid-stream-failure", pipelineChunkSize) // 1 chunk, 4 packets
	_, err := client.Upload(ctx, path, name, nil)
	require.NoError(t, err)

	chunks := fileChunks(t, c, name)
	require.Len(t, chunks, 1)
	want := []string{c.NodeID(0), c.NodeID(2), c.NodeID(3)}
	got := slices.Sorted(slices.Values(chunks[0].Replicas))
	assert.Equal(t, want, got, "replicas: the failed node 1 replaced by node 3")
	requireReplicasVerify(t, c, chunks[0])

	sum, n := downloadSHA(t, ctx, client, name)
	assert.Equal(t, len(data), n)
	assert.Equal(t, sha256.Sum256(data), sum, "downloaded content")
}

// requireFreeSpaceOrder waits until the FSM reports storage node i with
// more free space than node i+1, for every i: the order placement uses.
func requireFreeSpaceOrder(t *testing.T, c *testutil.TestCluster) {
	t.Helper()
	require.Eventually(t, func() bool {
		var prev uint64
		for i := range c.StorageNodes {
			n, err := c.MetaApp.FSM.GetNode(c.NodeID(i))
			if err != nil || n.FreeSpace == 0 || (i > 0 && n.FreeSpace >= prev) {
				return false
			}
			prev = n.FreeSpace
		}
		return true
	}, 10*time.Second, 50*time.Millisecond, "the FSM must see the nodes' capacities in descending order")
}

// TestPipeline_CommitWThenRepairToRF breaks one node of the only possible
// chain. With no node to replace it, the client writes to the two left,
// which meets W, and commits; repair then brings the chunk to RF, writing
// the third copy to the node that failed.
func TestPipeline_CommitWThenRepairToRF(t *testing.T) {
	c := startPipelineCluster(t, 3,
		testutil.ForStorageNode(2, testutil.WithStorageServerOptions(grpc.StreamInterceptor(testutil.FailWriteChunkOnce(1)))),
	)
	client := newPipelineClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const name = "commit-w-then-repair.bin"
	path, data := writeSourceFile(t, "commit-w-then-repair", pipelineChunkSize) // 1 chunk, 4 packets
	_, err := client.Upload(ctx, path, name, nil)
	require.NoError(t, err)

	chunks := fileChunks(t, c, name)
	require.Len(t, chunks, 1)
	chunkID := chunks[0].ChunkID
	assert.Len(t, chunks[0].Replicas, pipelineW, "committed on W nodes: %v", chunks[0].Replicas)
	assert.NotContains(t, chunks[0].Replicas, c.NodeID(2), "the failed node is not a replica yet")

	require.Eventually(t, func() bool {
		ck, err := c.MetaApp.FSM.GetChunk(chunkID)
		return err == nil && len(ck.Replicas) == pipelineRF
	}, 15*time.Second, 100*time.Millisecond, "repair must bring the chunk to RF")

	ck, err := c.MetaApp.FSM.GetChunk(chunkID)
	require.NoError(t, err)
	assert.Contains(t, ck.Replicas, c.NodeID(2), "repair writes the third copy to node 2")
	sum, err := c.Store(2).Verify(chunkID)
	require.NoError(t, err, "node 2's copy must verify")
	assert.Equal(t, ck.Checksum, sum, "node 2's copy checksum")
	requireReplicasVerify(t, c, ck)

	got, n := downloadSHA(t, ctx, client, name)
	assert.Equal(t, len(data), n)
	assert.Equal(t, sha256.Sum256(data), got, "downloaded content")
}

// TestUpload_ZeroByteRoundTrip uploads an empty file: it is listed with
// size 0 and downloads as a 0-byte file.
func TestUpload_ZeroByteRoundTrip(t *testing.T) {
	c := startPipelineCluster(t, 3)
	client := newPipelineClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const name = "zero-byte.bin"
	path, _ := writeSourceFile(t, "zero-byte", 0)
	_, err := client.Upload(ctx, path, name, nil)
	require.NoError(t, err)

	files, err := client.List(ctx, name)
	require.NoError(t, err)
	idx := slices.IndexFunc(files, func(f dfsclient.FileInfo) bool { return f.FileName == name })
	require.GreaterOrEqual(t, idx, 0, "List must show %s: %+v", name, files)
	assert.Equal(t, int64(0), files[idx].FileSize)

	out := filepath.Join(t.TempDir(), "zero-byte-downloaded.bin")
	_, err = client.Download(ctx, name, out, nil)
	require.NoError(t, err)
	got, err := os.ReadFile(out)
	require.NoError(t, err)
	assert.Empty(t, got, "the download is a 0-byte file")
}

// TestUpload_ResumeAfterInterrupt interrupts an upload after its first
// chunk and finishes it with ResumeUpload.
func TestUpload_ResumeAfterInterrupt(t *testing.T) {
	c := startPipelineCluster(t, 3)
	client := newPipelineClient(t, c, dfsclient.WithMaxParallelUploads(1))

	const name = "resume-after-interrupt.bin"
	path, data := writeSourceFile(t, "resume-after-interrupt", 2*pipelineChunkSize+777) // 3 chunks

	upCtx, interrupt := context.WithCancel(context.Background())
	defer interrupt()
	res, err := client.Upload(upCtx, path, name, func(info dfsclient.ProgressInfo) {
		if info.ChunkIndex == 0 && info.Err == nil {
			interrupt()
		}
	})
	require.Error(t, err, "the interrupted upload must fail")
	require.NotNil(t, res)
	require.Equal(t, 3, res.ChunksTotal)
	require.Equal(t, 1, res.ChunksDone, "only chunk 0 finished before the interrupt")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var resumedDone []int
	res, err = client.ResumeUpload(ctx, path, name, func(info dfsclient.ProgressInfo) {
		if info.Err == nil {
			resumedDone = append(resumedDone, info.ChunkIndex)
		}
	})
	require.NoError(t, err)
	assert.Equal(t, 3, res.ChunksDone)
	assert.ElementsMatch(t, []int{0, 1, 2}, resumedDone, "every chunk reported done")

	got, n := downloadSHA(t, ctx, client, name)
	assert.Equal(t, len(data), n)
	assert.Equal(t, sha256.Sum256(data), got, "downloaded content")
}
