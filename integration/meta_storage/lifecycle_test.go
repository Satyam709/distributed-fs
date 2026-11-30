//go:build integration

package meta_storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/metadata"
	"github.com/satyam709/distributed-fs/metadata/fsm"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Regression tests for the node and file lifecycle: a dead storage node
// coming back, deleted and abandoned files being reclaimed, a retried chunk
// upload, and re-using a deleted file's name.

const (
	lifecycleRF        = 3
	lifecycleChunkSize = 64 * 1024
	// lifecyclePoll is how often Eventually re-checks a condition.
	lifecyclePoll = 100 * time.Millisecond
)

// sharedRun numbers the runs of the tests that use the shared cluster, so
// their file IDs and names stay unique under -count.
var sharedRun atomic.Int64

// uniqueName returns base suffixed with this run's number.
func uniqueName(base string, run int64) string {
	return fmt.Sprintf("%s-%d", base, run)
}

// startLifecycleCluster starts 1 metadata and 3 storage nodes (replication
// factor 3) with fast liveness, repair and block reports, then applies
// opts to the metadata config. The cluster is shut down when the test ends.
func startLifecycleCluster(t *testing.T, opts ...testutil.MetaOption) *testutil.TestCluster {
	t.Helper()
	metaOpts := append([]testutil.MetaOption{testutil.FastLiveness}, opts...)
	cfg := testutil.BuildMetaConfig("meta-lifecycle-1", testutil.NextRaftAddr(), t.TempDir(), true, lifecycleRF,
		time.Second, 3*time.Second, 200*time.Millisecond, metaOpts...)
	c := testutil.StartTestClusterWith(t, lifecycleRF, cfg, testutil.FastStorage)
	t.Cleanup(c.Shutdown)
	return c
}

// twoChunkPayloads returns the chunks of a two-chunk file: a full first
// chunk and a short last one, both derived from seed.
func twoChunkPayloads(seed string) [][]byte {
	return [][]byte{
		bytes.Repeat([]byte(seed), lifecycleChunkSize/len(seed)),
		[]byte("tail of " + seed),
	}
}

// uploadFile creates fileID as name, uploads each payload as one chunk
// through its placement's primary, waits until every chunk is committed
// with a full replica set, and commits the file. Returns the chunk IDs.
func uploadFile(t *testing.T, ctx context.Context, c *testutil.TestCluster, fileID, name string, payloads [][]byte) []string {
	t.Helper()
	chunkIDs := make([]string, len(payloads))
	var size int64
	var whole []byte
	for i, p := range payloads {
		chunkIDs[i] = fileID + "-ck-" + string(rune('0'+i))
		size += int64(len(p))
		whole = append(whole, p...)
	}

	resp, err := c.MetaC.CreateFile(ctx, &pb_meta.CreateFileRequest{
		FileId: fileID, FileName: name, FileSize: size, ChunkSize: lifecycleChunkSize, ChunkIds: chunkIDs,
	})
	require.NoError(t, err)
	require.Len(t, resp.Placements, len(payloads))

	for i, pl := range resp.Placements {
		var replicaAddrs []string
		for _, r := range pl.Replicas {
			replicaAddrs = append(replicaAddrs, r.Address)
		}
		testutil.PutChunkData(t, ctx, testutil.DialStorage(t, pl.Primary.Address), chunkIDs[i], fileID, payloads[i], replicaAddrs)
	}
	for _, id := range chunkIDs {
		waitForReplicas(t, c, id, lifecycleRF)
	}

	sum := sha256.Sum256(whole)
	_, err = c.MetaC.CommitFile(ctx, &pb_meta.CommitFileRequest{FileId: fileID, FileSize: size, Checksum: sum[:]})
	require.NoError(t, err)
	return chunkIDs
}

// waitForReplicas waits until chunkID is complete and has want serving
// replicas.
func waitForReplicas(t *testing.T, c *testutil.TestCluster, chunkID string, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		ck, err := c.MetaApp.FSM.GetChunk(chunkID)
		if err != nil || ck.Status != fsm.ChunkStatusComplete {
			return false
		}
		v, err := c.MetaApp.FSM.ReplicaView(chunkID)
		return err == nil && v.Durable == want
	}, 15*time.Second, lifecyclePoll, "chunk %s never reached %d serving replicas", chunkID, want)
}

// waitForNodeStatus waits until the FSM shows nodeID in status want.
func waitForNodeStatus(t *testing.T, c *testutil.TestCluster, nodeID string, want fsm.NodeStatus, within time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool {
		n, err := c.MetaApp.FSM.GetNode(nodeID)
		return err == nil && n.Status == want
	}, within, lifecyclePoll, "node %s never became %s", nodeID, want)
}

// TestDeadNodeRevival_RestoresReplicas stops a storage node's heartbeats
// until metadata declares it dead and evicts its replicas, then restarts it
// on the same data directory. Its full block report must put its copies
// back into the replica lists: with three nodes and RF 3 there is no other
// place to re-replicate to, so the revived node's copies are the only way
// back to RF.
func TestDeadNodeRevival_RestoresReplicas(t *testing.T) {
	c := startLifecycleCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	payloads := twoChunkPayloads("revive")
	chunkIDs := uploadFile(t, ctx, c, "revival-file", "revival.dat", payloads)

	const victim = 1
	victimID := c.StorageNodes[victim].GetNodeID()
	for _, id := range chunkIDs {
		ck, err := c.MetaApp.FSM.GetChunk(id)
		require.NoError(t, err)
		require.Contains(t, ck.Replicas, victimID)
	}

	// Stop does not deregister, so metadata only learns of the absence
	// through missed heartbeats.
	c.StorageNodes[victim].Stop()
	waitForNodeStatus(t, c, victimID, fsm.NodeStatusDead, 15*time.Second)
	for _, id := range chunkIDs {
		require.Eventually(t, func() bool {
			ck, err := c.MetaApp.FSM.GetChunk(id)
			return err == nil && !slices.Contains(ck.Replicas, victimID)
		}, 10*time.Second, lifecyclePoll, "dead node's replica of %s never evicted", id)
	}

	c.RestartStorageNode(t, victim)
	waitForNodeStatus(t, c, victimID, fsm.NodeStatusAlive, 15*time.Second)

	for _, id := range chunkIDs {
		require.Eventually(t, func() bool {
			ck, err := c.MetaApp.FSM.GetChunk(id)
			if err != nil || !slices.Contains(ck.Replicas, victimID) {
				return false
			}
			v, err := c.MetaApp.FSM.ReplicaView(id)
			return err == nil && v.Durable >= lifecycleRF
		}, 20*time.Second, lifecyclePoll, "revived node's copy of %s never restored", id)
	}

	// The revived node still serves its copies.
	for i, id := range chunkIDs {
		got := testutil.GetChunkData(t, ctx, c.StorageCs[victim], id)
		assert.Equal(t, payloads[i], got, "chunk %s served by the revived node", id)
	}
}

// TestDelete_ReclaimsStorage deletes a file and expects every storage node
// to drop its chunks, and metadata to forget the file, within 10s.
func TestDelete_ReclaimsStorage(t *testing.T) {
	c := startLifecycleCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const fileID = "reclaim-file"
	chunkIDs := uploadFile(t, ctx, c, fileID, "reclaim.dat", twoChunkPayloads("reclaim"))
	for i, n := range c.StorageNodes {
		held, err := n.GetChunkList()
		require.NoError(t, err)
		for _, id := range chunkIDs {
			require.Contains(t, held, id, "storage node %d before the delete", i)
		}
	}

	_, err := c.MetaC.DeleteFile(ctx, &pb_meta.DeleteFileRequest{FileId: fileID})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		for _, n := range c.StorageNodes {
			held, err := n.GetChunkList()
			if err != nil {
				return false
			}
			for _, id := range chunkIDs {
				if slices.Contains(held, id) {
					return false
				}
			}
		}
		return true
	}, 10*time.Second, lifecyclePoll, "storage nodes still hold the deleted file's chunks")

	require.Eventually(t, func() bool {
		_, err := c.MetaApp.FSM.GetFile(fileID)
		return errors.Is(err, fsm.ErrFileNotFound)
	}, 10*time.Second, lifecyclePoll, "metadata still has the deleted file")
	for _, id := range chunkIDs {
		_, err := c.MetaApp.FSM.GetChunk(id)
		assert.ErrorIs(t, err, fsm.ErrChunkNotFound, "chunk %s purged", id)
	}
}

// TestAbandonedUpload_Expires creates a file and never uploads it: once
// its upload lease (2s) runs out the collector deletes it, freeing its
// name.
func TestAbandonedUpload_Expires(t *testing.T) {
	c := startLifecycleCluster(t, func(cfg *metadata.NodeConfig) {
		cfg.UploadLeaseTTL = 2 * time.Second
		cfg.GCInterval = 200 * time.Millisecond
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const fileID, name = "abandoned-file", "abandoned.dat"
	_, err := c.MetaC.CreateFile(ctx, &pb_meta.CreateFileRequest{
		FileId: fileID, FileName: name, FileSize: 10, ChunkSize: lifecycleChunkSize, ChunkIds: []string{"abandoned-ck"},
	})
	require.NoError(t, err)
	f, err := c.MetaApp.FSM.GetFile(fileID)
	require.NoError(t, err)
	require.Equal(t, fsm.FileStatusCreating, f.Status)

	require.Eventually(t, func() bool {
		_, err := c.MetaApp.FSM.GetFile(fileID)
		return errors.Is(err, fsm.ErrFileNotFound)
	}, 5*time.Second, lifecyclePoll, "abandoned upload never expired")
	_, err = c.MetaApp.FSM.GetChunk("abandoned-ck")
	assert.ErrorIs(t, err, fsm.ErrChunkNotFound)

	_, err = c.MetaC.StatFile(ctx, &pb_meta.StatFileRequest{FileName: name})
	assert.Equal(t, codes.NotFound, status.Code(err), "the name is free again")
}

// TestPutChunkRetryAfterCommit_Succeeds sends the same chunk twice, as a
// client does when the first attempt's response was lost after the commit.
// The retry must succeed and leave the chunk intact.
func TestPutChunkRetryAfterCommit_Succeeds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	run := sharedRun.Add(1)
	fileID, chunkID := uniqueName("put-retry-file", run), uniqueName("put-retry-ck", run)
	payload := []byte("a chunk uploaded twice with identical content")
	resp, err := tc.MetaC.CreateFile(ctx, &pb_meta.CreateFileRequest{
		FileId: fileID, FileName: uniqueName("put-retry.dat", run), FileSize: int64(len(payload)),
		ChunkSize: lifecycleChunkSize, ChunkIds: []string{chunkID},
	})
	require.NoError(t, err)
	pl := resp.Placements[0]
	var replicaAddrs []string
	for _, r := range pl.Replicas {
		replicaAddrs = append(replicaAddrs, r.Address)
	}
	primary := testutil.DialStorage(t, pl.Primary.Address)

	first := testutil.PutChunkData(t, ctx, primary, chunkID, fileID, payload, replicaAddrs)
	waitForReplicas(t, tc, chunkID, len(tc.StorageNodes))
	second := testutil.PutChunkData(t, ctx, primary, chunkID, fileID, payload, replicaAddrs)
	assert.Equal(t, first, second)

	ck, err := tc.MetaApp.FSM.GetChunk(chunkID)
	require.NoError(t, err)
	assert.Equal(t, fsm.ChunkStatusComplete, ck.Status)
	assert.Equal(t, first, ck.Checksum)
	assert.Len(t, ck.Replicas, len(tc.StorageNodes))

	sum := sha256.Sum256(payload)
	_, err = tc.MetaC.CommitFile(ctx, &pb_meta.CommitFileRequest{FileId: fileID, FileSize: int64(len(payload)), Checksum: sum[:]})
	require.NoError(t, err)
	assert.Equal(t, payload, testutil.GetChunkData(t, ctx, primary, chunkID))
}

// TestReupload_SameNameAfterDelete deletes a file and immediately uploads
// different content under the same name, which must resolve to the new
// file.
func TestReupload_SameNameAfterDelete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	run := sharedRun.Add(1)
	name, oldID, newID := uniqueName("reupload.dat", run), uniqueName("reupload-old", run), uniqueName("reupload-new", run)
	oldPayloads := twoChunkPayloads("old")
	uploadFile(t, ctx, tc, oldID, name, oldPayloads)
	_, err := tc.MetaC.DeleteFile(ctx, &pb_meta.DeleteFileRequest{FileId: oldID})
	require.NoError(t, err)

	newPayloads := twoChunkPayloads("new!")
	newChunks := uploadFile(t, ctx, tc, newID, name, newPayloads)

	stat, err := tc.MetaC.StatFile(ctx, &pb_meta.StatFileRequest{FileName: name})
	require.NoError(t, err)
	assert.Equal(t, newID, stat.GetFile().GetFileId())
	assert.Equal(t, "complete", stat.GetFile().GetStatus())
	require.Len(t, stat.GetChunks(), len(newChunks))
	for i, ck := range stat.GetChunks() {
		assert.Equal(t, newChunks[i], ck.GetChunkId())
		require.NotEmpty(t, ck.GetReplicas())
		got := testutil.GetChunkData(t, ctx, testutil.DialStorage(t, ck.GetReplicas()[0]), ck.GetChunkId())
		assert.Equal(t, newPayloads[i], got, "chunk %d holds the new content", i)
	}
}
