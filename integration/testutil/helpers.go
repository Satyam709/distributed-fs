// Package testutil provides shared types and constructors for integration
// tests across the integration/ hierarchy. It is a regular (non-test) package
// so that sub-packages like metastore/, failover/, and e2e/ can import it.
//
// # Architecture
//
// The integration tests are split by concern into three sub-packages:
//
//	meta_storage/  — metadata↔storage gRPC interaction (shared cluster via TestMain)
//	failover/   — Raft leader election and crash recovery (per-test clusters)
//	e2e/        — dfsclient.Client SDK end-to-end (per-test clusters)
//
// # Running
//
//	make integration-test
//	# or:
//	go test -tags integration -race -count=1 -timeout 600s -v ./integration/...
//	go test -tags integration -run TestHeartbeat ./integration/meta_storage/
//
// # Cluster Constructors
//
//	TestCluster (1 meta + N storage):
//	    tc := StartTestCluster(t, 2)
//	    defer tc.Shutdown()
//
//	MultiMetaCluster (N metadata Raft nodes):
//	    mc := StartMultiMetadataCluster(t, 3)
//	    defer mc.Shutdown()
//
//	FullCluster (N meta + N storage, for client SDK tests):
//	    fc := StartFullCluster(t, 3, 3)
//	    defer fc.Shutdown()
//
//	Custom timings (MetaOption / StorageOption, e.g. FastLiveness, FastStorage):
//	    cfg := BuildMetaConfig(..., FastLiveness)
//	    tc := StartTestClusterWith(t, 3, cfg, FastStorage)
//	    fc := StartFullClusterWith(t, 3, 3, FullClusterOptions{Meta: ..., Storage: ...})
//	    tc.RestartStorageNode(t, i) // same data dir and node ID
//
// # Conventions
//
//	Use unique file/chunk IDs per test to avoid collisions within shared clusters.
//	Call defer cluster.Shutdown() after boot.
//	Use context.WithTimeout for test deadlines.
//	Packages without TestMain should use t.Parallel() where safe.
package testutil

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/internal/retry"
	"github.com/satyam709/distributed-fs/metadata"
	"github.com/satyam709/distributed-fs/storage"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/service"
	"github.com/satyam709/distributed-fs/storage/store"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TB is the subset of testing.TB used by cluster constructors.
// *testing.T implements this natively. Packages with TestMain provide
// their own implementation (e.g. a testingTShim) that satisfies TB.
type TB interface {
	Helper()
	Fatalf(format string, args ...any)
	Logf(format string, args ...any)
	TempDir() string
	Cleanup(func())
}

// ---------------------------------------------------------------------------
// Port allocator
// ---------------------------------------------------------------------------

var raftPort atomic.Int32

func init() {
	raftPort.Store(20000 + int32(os.Getpid()%100)*300)
}

func nextRaftAddr() string {
	port := raftPort.Add(1)
	return fmt.Sprintf("127.0.0.1:%d", port)
}

// NextRaftAddr returns the next available RAFT address for test clusters.
// Exported for use by per-test cluster constructors.
func NextRaftAddr() string {
	return nextRaftAddr()
}

// Repair scheduler timings for single-metadata test clusters: ticks and
// rescans are fast so repairs converge well within test deadlines.
const (
	testRepairTickInterval   = 500 * time.Millisecond
	testRepairJobTimeout     = 30 * time.Second
	testRepairRescanInterval = 5 * time.Second
)

// MetaOption adjusts a metadata node's config before the node is built.
type MetaOption func(*metadata.NodeConfig)

// StorageOption adjusts a storage node's config before the node is built.
type StorageOption func(*storage.StorageNodeConfig)

// FastLiveness shortens failure detection and repair so tests can wait for
// a node to turn dead (or alive again) within seconds: suspect after 1s
// without a heartbeat, dead after 3s, a 200ms watcher sweep and a 200ms
// repair tick. Pair it with FastStorage, whose heartbeats come often enough
// that a healthy node never looks suspect.
func FastLiveness(c *metadata.NodeConfig) {
	c.SuspectTimeout = 1 * time.Second
	c.DeadTimeout = 3 * time.Second
	c.WatcherInterval = 200 * time.Millisecond
	c.RepairTickInterval = 200 * time.Millisecond
}

// FastStorage makes a storage node heartbeat every 200ms and send a full
// block report every second.
func FastStorage(c *storage.StorageNodeConfig) {
	c.HeartbeatInterval = 200 * time.Millisecond
	c.FullBlockReportInterval = 1 * time.Second
}

// storageSpec is what a storage node was started with, kept so the node
// can be restarted on the same data directory.
type storageSpec struct {
	index     int
	dir       string
	metaAddrs []string
	rf        int
	opts      []StorageOption
	checksums interface{ CleanUp() }
}

// ---------------------------------------------------------------------------
// TestCluster — 1 metadata + N storage
// ---------------------------------------------------------------------------

type TestCluster struct {
	MetaApp  *metadata.MetadataApp
	MetaAddr string
	MetaConn *grpc.ClientConn
	MetaC    pb_meta.MetadataServiceClient

	StorageNodes []*storage.StorageNode
	StorageAddrs []string
	StorageConns []*grpc.ClientConn
	StorageCs    []pb_storage.StorageServiceClient

	storageSpecs []*storageSpec
	cleanups     []func()
}

// StartTestCluster starts 1 metadata node and numStorage storage nodes with
// a replication factor of numStorage.
func StartTestCluster(t TB, numStorage int) *TestCluster {
	t.Helper()

	raftDir := t.TempDir()
	metaCfg := metadata.NodeConfig{
		NodeID:            "meta-test-1",
		GRPCAddr:          "127.0.0.1:0",
		RaftAddr:          nextRaftAddr(),
		RaftDir:           raftDir,
		Bootstrap:         true,
		ReplicationFactor: numStorage,
		MinWriteReplicas:  metadata.DefaultMinWriteReplicas,
		SuspectTimeout:    3 * time.Second,
		DeadTimeout:       6 * time.Second,
		WatcherInterval:   1 * time.Second,
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   500 * time.Millisecond,
		SnapshotInterval:  30 * time.Second,
		SnapshotThreshold: 8192,
		SnapshotRetain:    1,

		RepairTickInterval:   testRepairTickInterval,
		RepairJobTimeout:     testRepairJobTimeout,
		MaxRepairAttempts:    metadata.DefaultMaxRepairAttempts,
		RepairRescanInterval: testRepairRescanInterval,
		DoneJobRetention:     metadata.DefaultDoneJobRetention,

		UploadLeaseTTL:   metadata.DefaultUploadLeaseTTL,
		GCInterval:       metadata.DefaultGCInterval,
		DeleteBatchLimit: metadata.DefaultDeleteBatchLimit,
	}
	return StartTestClusterWith(t, numStorage, metaCfg)
}

// StartTestClusterWith starts one metadata node with metaCfg (see
// BuildMetaConfig) and numStorage storage nodes, each adjusted by
// storageOpts. The storage nodes use metaCfg's replication factor.
func StartTestClusterWith(t TB, numStorage int, metaCfg metadata.NodeConfig, storageOpts ...StorageOption) *TestCluster {
	t.Helper()
	c := &TestCluster{}

	app, err := metadata.NewMetadataApp(metaCfg)
	if err != nil {
		t.Fatalf("NewMetadataApp: %v", err)
	}
	c.MetaApp = app

	ctx := context.Background()
	if err := app.Run(ctx); err != nil {
		t.Fatalf("MetadataApp.Run: %v", err)
	}
	c.MetaAddr = app.BoundGRPCAddr()
	t.Logf("metadata gRPC listening on %s", c.MetaAddr)

	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	c.MetaConn, err = grpc.NewClient(c.MetaAddr, opts...)
	if err != nil {
		t.Fatalf("dial metadata: %v", err)
	}
	c.MetaC = pb_meta.NewMetadataServiceClient(c.MetaConn)

	logger := logging.NewCLogger()
	for i := range numStorage {
		spec := &storageSpec{
			index: i, dir: t.TempDir(), metaAddrs: []string{c.MetaAddr},
			rf: metaCfg.ReplicationCount(), opts: storageOpts,
		}
		node, addr := spec.start(t, logger, &c.cleanups)

		conn, err := grpc.NewClient(addr, opts...)
		if err != nil {
			t.Fatalf("dial storage %d: %v", i, err)
		}
		c.storageSpecs = append(c.storageSpecs, spec)
		c.StorageNodes = append(c.StorageNodes, node)
		c.StorageAddrs = append(c.StorageAddrs, addr)
		c.StorageConns = append(c.StorageConns, conn)
		c.StorageCs = append(c.StorageCs, pb_storage.NewStorageServiceClient(conn))
	}

	time.Sleep(500 * time.Millisecond)
	return c
}

// RestartStorageNode stops storage node i (if still running) and starts it
// again on the same data directory, so it keeps its node ID and chunks. The
// restarted node listens on a new address; the cluster's per-node fields
// are updated to match.
func (c *TestCluster) RestartStorageNode(t TB, i int) {
	t.Helper()
	c.StorageNodes[i].Stop()
	_ = c.StorageConns[i].Close()

	node, addr := c.storageSpecs[i].restart(t, &c.cleanups)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial restarted storage %d: %v", i, err)
	}
	c.StorageNodes[i] = node
	c.StorageAddrs[i] = addr
	c.StorageConns[i] = conn
	c.StorageCs[i] = pb_storage.NewStorageServiceClient(conn)
}

func (c *TestCluster) Shutdown() {
	for _, conn := range c.StorageConns {
		_ = conn.Close()
	}
	if c.MetaConn != nil {
		_ = c.MetaConn.Close()
	}
	for _, n := range c.StorageNodes {
		n.Stop()
	}
	if c.MetaApp != nil {
		_ = c.MetaApp.Shutdown(context.Background())
	}
	for i := len(c.cleanups) - 1; i >= 0; i-- {
		c.cleanups[i]()
	}
}

// ---------------------------------------------------------------------------
// MultiMetaCluster — N metadata Raft nodes
// ---------------------------------------------------------------------------

type MultiMetaCluster struct {
	Apps     []*metadata.MetadataApp
	Addrs    []string
	Conns    []*grpc.ClientConn
	Clients  []pb_meta.MetadataServiceClient
	cleanups []func()
}

func (m *MultiMetaCluster) Shutdown() {
	for _, conn := range m.Conns {
		_ = conn.Close()
	}
	for _, app := range m.Apps {
		_ = app.Shutdown(context.Background())
	}
	for i := len(m.cleanups) - 1; i >= 0; i-- {
		m.cleanups[i]()
	}
}

// StartMultiMetadataCluster starts numNodes metadata nodes forming one Raft
// group, each config adjusted by metaOpts.
func StartMultiMetadataCluster(t TB, numNodes int, metaOpts ...MetaOption) *MultiMetaCluster {
	t.Helper()
	mc := &MultiMetaCluster{}

	if numNodes < 2 {
		t.Fatalf("StartMultiMetadataCluster requires at least 2 nodes, got %d", numNodes)
	}

	raftAddrs := make(map[string]string, numNodes)
	for i := range numNodes {
		nodeID := fmt.Sprintf("meta-test-%d", i+1)
		raftAddrs[nodeID] = nextRaftAddr()
	}

	for i := range numNodes {
		nodeID := fmt.Sprintf("meta-test-%d", i+1)
		raftDir := t.TempDir()

		peers := make(map[string]string)
		for nid, addr := range raftAddrs {
			if nid != nodeID {
				peers[nid] = addr
			}
		}

		metaCfg := metadata.NodeConfig{
			NodeID:            nodeID,
			GRPCAddr:          "127.0.0.1:0",
			RaftAddr:          raftAddrs[nodeID],
			RaftDir:           raftDir,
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
		}
		for _, opt := range metaOpts {
			opt(&metaCfg)
		}

		app, err := metadata.NewMetadataApp(metaCfg)
		if err != nil {
			t.Fatalf("NewMetadataApp %d: %v", i, err)
		}
		mc.Apps = append(mc.Apps, app)
	}

	errCh := make(chan error, numNodes)
	type result struct {
		idx int
		app *metadata.MetadataApp
	}
	resCh := make(chan result, numNodes)

	for i, app := range mc.Apps {
		go func(idx int, a *metadata.MetadataApp) {
			if err := a.Run(context.Background()); err != nil {
				errCh <- fmt.Errorf("MetadataApp.Run %d: %w", idx, err)
				return
			}
			resCh <- result{idx: idx, app: a}
		}(i, app)
	}

	runningApps := make([]*metadata.MetadataApp, numNodes)
	for i := 0; i < numNodes; i++ {
		select {
		case err := <-errCh:
			t.Fatalf("%v", err)
		case r := <-resCh:
			runningApps[r.idx] = r.app
		}
	}
	mc.Apps = runningApps

	mc.Addrs = make([]string, numNodes)
	for i, app := range mc.Apps {
		mc.Addrs[i] = app.BoundGRPCAddr()
		nodeID := fmt.Sprintf("meta-test-%d", i+1)
		t.Logf("metadata node %q gRPC on %s raft on %s", nodeID, mc.Addrs[i], raftAddrs[nodeID])
	}

	time.Sleep(2 * time.Second)

	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	for _, addr := range mc.Addrs {
		conn, err := grpc.NewClient(addr, opts...)
		if err != nil {
			t.Fatalf("dial metadata %s: %v", addr, err)
		}
		mc.Conns = append(mc.Conns, conn)
		mc.Clients = append(mc.Clients, pb_meta.NewMetadataServiceClient(conn))
	}

	return mc
}

func (m *MultiMetaCluster) LeaderIndex() int {
	for i := range m.Apps {
		leaderAddr := m.Apps[i].LeaderRaftAddr()
		if leaderAddr != "" && leaderAddr == m.Apps[i].Config.RaftAdvertiseAddr() {
			return i
		}
	}
	return -1
}

func (m *MultiMetaCluster) FollowerIndices() []int {
	leader := m.LeaderIndex()
	var followers []int
	for i := range m.Apps {
		if i != leader {
			followers = append(followers, i)
		}
	}
	return followers
}

// ---------------------------------------------------------------------------
// FullCluster — N metadata + N storage (for client SDK E2E tests)
// ---------------------------------------------------------------------------

type FullCluster struct {
	MetaCluster *MultiMetaCluster

	StorageNodes []*storage.StorageNode
	StorageAddrs []string
	cleanups     []func()
}

// FullClusterOptions adjusts the nodes of a FullCluster.
type FullClusterOptions struct {
	Meta    []MetaOption    // applied to every metadata node's config
	Storage []StorageOption // applied to every storage node's config
}

// StartFullCluster starts nMeta metadata nodes and nStorage storage nodes
// with default test timings.
func StartFullCluster(t TB, nMeta, nStorage int) *FullCluster {
	t.Helper()
	return StartFullClusterWith(t, nMeta, nStorage, FullClusterOptions{})
}

// StartFullClusterWith starts nMeta metadata nodes and nStorage storage
// nodes, adjusted by o.
func StartFullClusterWith(t TB, nMeta, nStorage int, o FullClusterOptions) *FullCluster {
	t.Helper()
	fc := &FullCluster{}

	fc.MetaCluster = StartMultiMetadataCluster(t, nMeta, o.Meta...)
	metaAddrs := slices.Clone(fc.MetaCluster.Addrs)

	logger := logging.NewCLogger()
	for i := range nStorage {
		node, addr := startStorageNode(t, i, metaAddrs, logger, nStorage, &fc.cleanups, o.Storage...)
		fc.StorageNodes = append(fc.StorageNodes, node)
		fc.StorageAddrs = append(fc.StorageAddrs, addr)
	}

	time.Sleep(500 * time.Millisecond)
	return fc
}

func (fc *FullCluster) Shutdown() {
	for _, n := range fc.StorageNodes {
		n.Stop()
	}
	fc.MetaCluster.Shutdown()
	for i := len(fc.cleanups) - 1; i >= 0; i-- {
		fc.cleanups[i]()
	}
}

func (fc *FullCluster) MetaAddrs() []string {
	return fc.MetaCluster.Addrs
}

// ---------------------------------------------------------------------------
// startStorageNode — creates and starts a single storage node
// ---------------------------------------------------------------------------

// startStorageNode creates and starts a storage node connected to the given
// metadata addresses. cleanups receives deferred cleanup functions (e.g.,
// closing the checksum store). Returns the started node and its bound address.
func startStorageNode(t TB, i int, metaAddrs []string, logger *logging.CLogger, replicationFactor int, cleanups *[]func(), opts ...StorageOption) (*storage.StorageNode, string) {
	t.Helper()
	spec := &storageSpec{index: i, dir: t.TempDir(), metaAddrs: metaAddrs, rf: replicationFactor, opts: opts}
	return spec.start(t, logger, cleanups)
}

// restart closes the checksum index of the spec's previous incarnation
// (whose node must already be stopped) and starts a new node on the same
// data directory.
func (s *storageSpec) restart(t TB, cleanups *[]func()) (*storage.StorageNode, string) {
	t.Helper()
	if s.checksums != nil {
		s.checksums.CleanUp()
	}
	return s.start(t, logging.NewCLogger(), cleanups)
}

// start opens the node's stores in s.dir, recovers them and starts the
// node.
func (s *storageSpec) start(t TB, logger *logging.CLogger, cleanups *[]func()) (*storage.StorageNode, string) {
	t.Helper()
	i, dir, metaAddrs, replicationFactor := s.index, s.dir, s.metaAddrs, s.rf

	cs, err := store.NewChecksumIndexBoltDB[[]byte](store.ByteCodec{},
		store.WithDbPath[[]byte](dir),
	)
	if err != nil {
		t.Fatalf("checksum store %d: %v", i, err)
	}
	if err := cs.Open(); err != nil {
		t.Fatalf("checksum store open %d: %v", i, err)
	}
	*cleanups = append(*cleanups, cs.CleanUp)
	s.checksums = cs

	journal := service.NewJournal()
	ds, err := store.NewDiskStore(
		store.WithChecksumStore(cs),
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(256*1024*1024),
		store.WithChangeListener(journal),
	)
	if err != nil {
		t.Fatalf("disk store %d: %v", i, err)
	}
	report, err := ds.Recover()
	if err != nil {
		t.Fatalf("disk store %d recover: %v", i, err)
	}
	t.Logf("storage node %d recovery: %+v", i, report)

	rp := retry.Policy{MaxAttempts: 3, Base: 100 * time.Millisecond, Max: 5 * time.Second, Multiplier: 2.0}
	mc, err := metaclient.NewMetadataClient(metaAddrs, rp, 10*time.Second)
	if err != nil {
		t.Fatalf("metaclient %d: %v", i, err)
	}

	nodeID := fmt.Sprintf("storage-%d", i)
	cfg := storage.StorageNodeConfig{
		NodeID:            nodeID,
		GRPCAddr:          "127.0.0.1:0",
		MetadataAddrs:     metaAddrs,
		DataDir:           dir,
		Timeout:           30 * time.Second,
		HeartbeatInterval: 1 * time.Second,
		ReplicationFactor: replicationFactor,
		RPCTimeout:        10 * time.Second,
		RetryMaxAttempts:  3,
		RetryBaseBackoff:  100 * time.Millisecond,
		RetryMaxBackoff:   5 * time.Second,

		FullBlockReportInterval: storage.DefaultStorageFullBlockReportInterval,
		ShutdownTimeout:         5 * time.Second,
		PipelineWindow:          storage.DefaultStoragePipelineWindow,
		PipelineAckTimeout:      storage.DefaultStoragePipelineAckTimeout,
	}
	for _, opt := range s.opts {
		opt(&cfg)
	}

	node, err := storage.NewStorageNode(cfg, logger, ds, mc, journal)
	if err != nil {
		t.Fatalf("NewStorageNode %d: %v", i, err)
	}
	if err := node.Start(); err != nil {
		t.Fatalf("StorageNode.Start %d: %v", i, err)
	}

	addr := node.BoundAddr()
	t.Logf("storage node %q listening on %s", nodeID, addr)
	return node, addr
}

// ---------------------------------------------------------------------------
// Utility helpers for writing tests
// ---------------------------------------------------------------------------

func DialStorage(t *testing.T, addr string) pb_storage.StorageServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial storage %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb_storage.NewStorageServiceClient(conn)
}

// WriteChunkData writes data as chunkID of fileID through chain with the
// WriteChunk pipeline, starting at chain[0]. It fails the test unless every
// node of the chain confirms the chunk, and returns the chunk's SHA-256.
// The chunk is not committed: follow with CommitChunkData.
func WriteChunkData(t *testing.T, ctx context.Context, chain []pipeline.Node, fileID, chunkID string, data []byte) []byte {
	t.Helper()
	if len(chain) == 0 {
		t.Fatalf("WriteChunkData %s: empty chain", chunkID)
	}
	client := DialStorage(t, chain[0].Addr)
	sum := sha256.Sum256(data)
	h := pipeline.Header{ChunkID: chunkID, FileID: fileID, Generation: 1, Size: int64(len(data)), SHA256: sum[:]}
	res, err := pipeline.Send(ctx, client, chain, h, pipeline.BytesSource(data), pipeline.Options{})
	if err != nil {
		t.Fatalf("WriteChunkData %s: %v", chunkID, err)
	}
	if got := res.Confirmed(sum[:]); len(got) != len(chain) {
		t.Fatalf("WriteChunkData %s: %d of %d nodes confirmed: %v", chunkID, len(got), len(chain), res.Err())
	}
	return sum[:]
}

// CommitChunkData commits chunkID of fileID on nodeIDs, the nodes that
// confirmed its write, and fails the test on any error.
func CommitChunkData(t *testing.T, ctx context.Context, meta pb_meta.MetadataServiceClient, fileID, chunkID string, nodeIDs []string, sha []byte, size int64) {
	t.Helper()
	_, err := meta.CommitChunk(ctx, &pb_meta.CommitChunkRequest{
		ChunkId:        chunkID,
		FileId:         fileID,
		ConfirmedNodes: nodeIDs,
		Checksum:       sha,
		Size:           size,
	})
	if err != nil {
		t.Fatalf("CommitChunk %s on %v: %v", chunkID, nodeIDs, err)
	}
}

// PlacementChain returns the write chain of a placement: its primary, then
// its replicas.
func PlacementChain(pl *pb_meta.ChunkPlacement) []pipeline.Node {
	chain := []pipeline.Node{{ID: pl.GetPrimary().GetNodeId(), Addr: pl.GetPrimary().GetAddress()}}
	for _, r := range pl.GetReplicas() {
		chain = append(chain, pipeline.Node{ID: r.GetNodeId(), Addr: r.GetAddress()})
	}
	return chain
}

// NodeIDs returns the IDs of chain's nodes, in order.
func NodeIDs(chain []pipeline.Node) []string {
	ids := make([]string, len(chain))
	for i, n := range chain {
		ids[i] = n.ID
	}
	return ids
}

// UploadChunkData writes data through chain (see WriteChunkData) and commits
// it with every chain node confirmed, as a client does. It returns the
// chunk's SHA-256.
func UploadChunkData(t *testing.T, ctx context.Context, meta pb_meta.MetadataServiceClient, chain []pipeline.Node, fileID, chunkID string, data []byte) []byte {
	t.Helper()
	sha := WriteChunkData(t, ctx, chain, fileID, chunkID, data)
	CommitChunkData(t, ctx, meta, fileID, chunkID, NodeIDs(chain), sha, int64(len(data)))
	return sha
}

// BuildMetaConfig creates a metadata NodeConfig with the given parameters,
// then applies opts in order.
func BuildMetaConfig(nodeID, raftAddr, raftDir string, bootstrap bool, replicationFactor int,
	suspectTimeout, deadTimeout, watcherInterval time.Duration, opts ...MetaOption,
) metadata.NodeConfig {
	cfg := metadata.NodeConfig{
		NodeID:            nodeID,
		GRPCAddr:          "127.0.0.1:0",
		RaftAddr:          raftAddr,
		RaftDir:           raftDir,
		Bootstrap:         bootstrap,
		ReplicationFactor: replicationFactor,
		MinWriteReplicas:  metadata.DefaultMinWriteReplicas,
		SuspectTimeout:    suspectTimeout,
		DeadTimeout:       deadTimeout,
		WatcherInterval:   watcherInterval,
		HeartbeatTimeout:  500 * time.Millisecond,
		ElectionTimeout:   500 * time.Millisecond,
		SnapshotInterval:  120 * time.Second,
		SnapshotThreshold: 8192,
		SnapshotRetain:    1,

		RepairTickInterval:   testRepairTickInterval,
		RepairJobTimeout:     testRepairJobTimeout,
		MaxRepairAttempts:    metadata.DefaultMaxRepairAttempts,
		RepairRescanInterval: testRepairRescanInterval,
		DoneJobRetention:     metadata.DefaultDoneJobRetention,

		UploadLeaseTTL:   metadata.DefaultUploadLeaseTTL,
		GCInterval:       metadata.DefaultGCInterval,
		DeleteBatchLimit: metadata.DefaultDeleteBatchLimit,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

// NewMetadataApp creates and returns a MetadataApp from the given config.
func NewMetadataApp(cfg metadata.NodeConfig) (*metadata.MetadataApp, error) {
	return metadata.NewMetadataApp(cfg)
}

// DialMeta dials a metadata node and returns the connection and client.
func DialMeta(addr string) (*grpc.ClientConn, pb_meta.MetadataServiceClient, error) {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("dial metadata: %w", err)
	}
	return conn, pb_meta.NewMetadataServiceClient(conn), nil
}

// StartStorageNodeAt creates and starts a single storage node with a custom
// replication factor, its config adjusted by opts. cleanups receives
// deferred cleanup functions.
func StartStorageNodeAt(t TB, i int, metaAddrs []string, replicationFactor int, cleanups *[]func(), opts ...StorageOption) (*storage.StorageNode, string) {
	logger := logging.NewCLogger()
	return startStorageNode(t, i, metaAddrs, logger, replicationFactor, cleanups, opts...)
}

// DialStorageFull dials a storage node and returns the connection and a
// storage client.
func DialStorageFull(addr string) (*grpc.ClientConn, pb_storage.StorageServiceClient) {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		panic(fmt.Sprintf("dial storage %s: %v", addr, err))
	}
	return conn, pb_storage.NewStorageServiceClient(conn)
}

func GetChunkData(t *testing.T, ctx context.Context, client pb_storage.StorageServiceClient, chunkID string) []byte {
	t.Helper()
	stream, err := client.GetChunk(ctx, &pb_storage.GetChunkRequest{ChunkId: chunkID})
	if err != nil {
		t.Fatalf("GetChunk: %v", err)
	}

	var buf []byte
	for {
		frame, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("GetChunk recv: %v", err)
		}
		buf = append(buf, frame.Data...)
		if frame.IsLast {
			break
		}
	}
	return buf
}
