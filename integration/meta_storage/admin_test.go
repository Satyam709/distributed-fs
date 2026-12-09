//go:build integration

package meta_storage

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/internal/leaderclient"
	"github.com/satyam709/distributed-fs/internal/retry"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	adminChunkSize = 64 * 1024
	// adminFileSize spans four chunks, the last one partial.
	adminFileSize = 3*adminChunkSize + 1000
)

// startAdminCluster starts one metadata node with fast liveness and
// numStorage fast-heartbeating storage nodes with replication factor rf.
// Storage node i runs in zone "zone-<i>" at a distinct geo point.
func startAdminCluster(t *testing.T, numStorage, rf int) (*testutil.TestCluster, pb_meta.AdminServiceClient) {
	t.Helper()
	cfg := testutil.BuildMetaConfig(fmt.Sprintf("meta-admin-%s", t.Name()), testutil.NextRaftAddr(), t.TempDir(), true, rf,
		time.Second, 3*time.Second, 200*time.Millisecond, testutil.FastLiveness)
	opts := []testutil.StorageOption{testutil.FastStorage}
	for i := range numStorage {
		loc := topology.Location{Zone: fmt.Sprintf("zone-%d", i), Geo: &topology.Geo{Lat: float64(10 + i), Lon: float64(70 + i)}}
		opts = append(opts, testutil.ForStorageNode(i, testutil.WithStorageLocation(loc)))
	}
	c := testutil.StartTestClusterWith(t, numStorage, cfg, opts...)
	t.Cleanup(c.Shutdown)
	return c, pb_meta.NewAdminServiceClient(c.MetaConn)
}

// uploadAdminFile uploads an adminFileSize file through the client SDK and
// returns its ID.
func uploadAdminFile(t *testing.T, metaAddr, name string) string {
	t.Helper()
	dir := t.TempDir()
	client, err := dfsclient.New(
		dfsclient.WithMetadataAddrs(metaAddr),
		dfsclient.WithChunkSize(adminChunkSize),
		dfsclient.WithManifestDir(filepath.Join(dir, "manifests")),
		dfsclient.WithOutputDir(filepath.Join(dir, "downloads")),
		dfsclient.WithRetryAttempts(3),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	data := bytes.Repeat([]byte("admin-layout-"), adminFileSize/13+1)[:adminFileSize]
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := client.UploadReader(ctx, bytes.NewReader(data), int64(len(data)), name, nil)
	require.NoError(t, err)
	require.Equal(t, 4, res.ChunksTotal)
	return res.FileID
}

func TestClusterStatus_ReportsLeaderNodesAndHealth(t *testing.T) {
	c, admin := startAdminCluster(t, 3, 3)
	uploadAdminFile(t, c.MetaAddr, "admin/health.bin")
	ctx := context.Background()

	var resp *pb_meta.ClusterStatusResponse
	require.Eventually(t, func() bool {
		var err error
		resp, err = admin.ClusterStatus(ctx, &pb_meta.ClusterStatusRequest{})
		return err == nil && resp.GetChunkHealth().GetHealthy() == 4
	}, 20*time.Second, 100*time.Millisecond, "every chunk reaches RF")

	assert.NotEmpty(t, resp.GetRaft().GetLeaderId())
	assert.Positive(t, resp.GetRaft().GetTerm())
	assert.Equal(t, &pb_meta.ChunkHealth{Healthy: 4}, resp.GetChunkHealth())
	assert.Equal(t, int32(3), resp.GetReplicationFactor())
	assert.Equal(t, int32(metadata.DefaultMinWriteReplicas), resp.GetMinWriteReplicas())

	require.Len(t, resp.GetMetadataNodes(), 1)
	assert.True(t, resp.GetMetadataNodes()[0].GetLeader())
	assert.Equal(t, c.MetaAddr, resp.GetMetadataNodes()[0].GetGrpcAddr())

	nodes := resp.GetStorageNodes()
	require.Len(t, nodes, 3)
	assert.True(t, slices.IsSortedFunc(nodes, func(a, b *pb_meta.StorageNodeStatus) int {
		return strings.Compare(a.GetNodeId(), b.GetNodeId())
	}), "storage nodes are sorted by ID")
	for _, n := range nodes {
		assert.Equal(t, "alive", n.GetStatus(), n.GetNodeId())
		assert.Positive(t, n.GetLastHeartbeatUnixMs(), n.GetNodeId())
		assert.NotNil(t, n.GetLocation().GetGeo(), n.GetNodeId())
	}
}

func TestClusterStatus_NoStorageNodes(t *testing.T) {
	_, admin := startAdminCluster(t, 0, 3)
	resp, err := admin.ClusterStatus(context.Background(), &pb_meta.ClusterStatusRequest{})
	require.NoError(t, err)
	assert.NotEmpty(t, resp.GetRaft().GetLeaderId())
	assert.Empty(t, resp.GetStorageNodes())
	assert.Equal(t, &pb_meta.ChunkHealth{}, resp.GetChunkHealth())
}

func TestClusterStatus_FollowerRedirects(t *testing.T) {
	mc := testutil.StartMultiMetadataCluster(t, 3)
	t.Cleanup(mc.Shutdown)
	require.GreaterOrEqual(t, mc.LeaderIndex(), 0, "cluster must have a leader")
	followers := mc.FollowerIndices()
	require.NotEmpty(t, followers)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rp := retry.Policy{MaxAttempts: 5, Base: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
	lc, err := leaderclient.New(ctx, []string{mc.Addrs[followers[0]]}, rp)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lc.Close() })

	resp, err := pb_meta.NewAdminServiceClient(lc).ClusterStatus(ctx, &pb_meta.ClusterStatusRequest{})
	require.NoError(t, err)
	assert.NotEmpty(t, resp.GetRaft().GetLeaderId())
	require.Len(t, resp.GetMetadataNodes(), 3)
	leaders := 0
	for _, p := range resp.GetMetadataNodes() {
		if p.GetLeader() {
			leaders++
			assert.Equal(t, resp.GetRaft().GetLeaderId(), p.GetNodeId())
		}
	}
	assert.Equal(t, 1, leaders)
}

// TestClusterStatus_EveryMetadataNodeLocated gives each of three metadata
// nodes its own location: every peer, followers included, must report it.
func TestClusterStatus_EveryMetadataNodeLocated(t *testing.T) {
	locs := make(map[string]topology.Location, 3)
	var opts []testutil.MetaOption
	for i := range 3 {
		loc := topology.Location{
			Zone:   fmt.Sprintf("meta-zone-%d", i),
			Region: fmt.Sprintf("meta-region-%d", i),
			Geo:    &topology.Geo{Lat: float64(-20 + i), Lon: float64(100 + i)},
		}
		locs[fmt.Sprintf("meta-test-%d", i+1)] = loc
		opts = append(opts, testutil.ForMetaNode(i, testutil.WithMetaLocation(loc)))
	}
	mc := testutil.StartMultiMetadataCluster(t, 3, opts...)
	t.Cleanup(mc.Shutdown)
	require.GreaterOrEqual(t, mc.LeaderIndex(), 0, "cluster must have a leader")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rp := retry.Policy{MaxAttempts: 5, Base: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
	lc, err := leaderclient.New(ctx, mc.Addrs, rp)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lc.Close() })
	admin := pb_meta.NewAdminServiceClient(lc)

	grpcAddrs := make(map[string]string, 3)
	for i, app := range mc.Apps {
		grpcAddrs[app.Config.NodeID] = mc.Addrs[i]
	}
	var resp *pb_meta.ClusterStatusResponse
	located := assert.Eventually(t, func() bool {
		resp, err = admin.ClusterStatus(ctx, &pb_meta.ClusterStatusRequest{})
		if err != nil || len(resp.GetMetadataNodes()) != 3 {
			return false
		}
		for _, p := range resp.GetMetadataNodes() {
			if p.GetLocation().GetZone() == "" || p.GetGrpcAddr() == "" {
				return false
			}
		}
		return true
	}, 20*time.Second, 200*time.Millisecond, "every metadata node registers its location")
	require.True(t, located, "last ClusterStatus: %v (err %v)", resp, err)

	for _, p := range resp.GetMetadataNodes() {
		want := locs[p.GetNodeId()]
		assert.Equal(t, want.Zone, p.GetLocation().GetZone(), p.GetNodeId())
		assert.Equal(t, want.Region, p.GetLocation().GetRegion(), p.GetNodeId())
		assert.InDelta(t, want.Geo.Lat, p.GetLocation().GetGeo().GetLat(), 0, p.GetNodeId())
		assert.InDelta(t, want.Geo.Lon, p.GetLocation().GetGeo().GetLon(), 0, p.GetNodeId())
		assert.Equal(t, grpcAddrs[p.GetNodeId()], p.GetGrpcAddr(), p.GetNodeId())
	}
}

func TestFileLayout_ByNameAndID(t *testing.T) {
	c, admin := startAdminCluster(t, 3, 3)
	const name = "admin/layout.bin"
	fileID := uploadAdminFile(t, c.MetaAddr, name)
	ctx := context.Background()

	byID, err := admin.FileLayout(ctx, &pb_meta.FileLayoutRequest{FileId: fileID})
	require.NoError(t, err)
	byName, err := admin.FileLayout(ctx, &pb_meta.FileLayoutRequest{FileName: name})
	require.NoError(t, err)

	for _, resp := range []*pb_meta.FileLayoutResponse{byID, byName} {
		assert.Equal(t, fileID, resp.GetFile().GetFileId())
		assert.Equal(t, name, resp.GetFile().GetFileName())
		assert.Equal(t, "complete", resp.GetFile().GetStatus())
		require.Len(t, resp.GetChunks(), 4)
		for i, ck := range resp.GetChunks() {
			assert.Equal(t, int32(i), ck.GetIndex(), "chunks in index order")
			assert.Equal(t, resp.GetFile().GetChunkIds()[i], ck.GetChunkId())
			assert.Equal(t, "complete", ck.GetStatus())
			assert.GreaterOrEqual(t, len(ck.GetReplicas()), metadata.DefaultMinWriteReplicas)
			for _, r := range ck.GetReplicas() {
				assert.NotEmpty(t, r.GetAddress())
				assert.Equal(t, "alive", r.GetNodeStatus())
				assert.Regexp(t, `^zone-\d$`, r.GetLocation().GetZone())
				assert.NotNil(t, r.GetLocation().GetGeo())
			}
		}
	}
}

func TestFileLayout_InvalidArgument(t *testing.T) {
	admin := pb_meta.NewAdminServiceClient(tc.MetaConn)
	ctx := context.Background()

	_, err := admin.FileLayout(ctx, &pb_meta.FileLayoutRequest{})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "neither set")
	_, err = admin.FileLayout(ctx, &pb_meta.FileLayoutRequest{FileId: "x", FileName: "x"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err), "both set")
	_, err = admin.FileLayout(ctx, &pb_meta.FileLayoutRequest{FileId: "admin-no-such-file"})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestListRepairJobs_AfterNodeKill(t *testing.T) {
	// Four nodes with RF=3, so a dead node's chunks have a repair target.
	c, admin := startAdminCluster(t, 4, 3)
	fileID := uploadAdminFile(t, c.MetaAddr, "admin/repair.bin")
	ctx := context.Background()

	layout, err := admin.FileLayout(ctx, &pb_meta.FileLayoutRequest{FileId: fileID})
	require.NoError(t, err)
	victim := layout.GetChunks()[0].GetReplicas()[0].GetNodeId()
	idx := -1
	for i := range c.StorageNodes {
		if c.NodeID(i) == victim {
			idx = i
		}
	}
	require.GreaterOrEqual(t, idx, 0)
	c.StorageNodes[idx].Stop()

	// Dead after 3s (FastLiveness), then the next repair tick creates jobs.
	require.Eventually(t, func() bool {
		resp, err := admin.ListRepairJobs(ctx, &pb_meta.ListRepairJobsRequest{})
		if err != nil {
			return false
		}
		for _, j := range resp.GetJobs() {
			switch j.GetStatus() {
			case "pending", "in-progress", "done":
				return true
			}
		}
		return false
	}, 20*time.Second, 200*time.Millisecond, "a repair job appears after the node dies")
}
