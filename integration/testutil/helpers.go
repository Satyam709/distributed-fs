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
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/internal/retry"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/metadata"
	"github.com/satyam709/distributed-fs/storage"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/service"
	"github.com/satyam709/distributed-fs/storage/store"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

// Raft addresses must be known before a metadata node starts (peers list
// each other, and a bootstrap configuration names every member), so the
// raft transport cannot simply bind port 0. Instead the kernel picks a port
// that is free on every interface at the time of the call, the probe
// listener is released, and the port is handed out once per process. The
// short window before the raft transport binds the port is covered by
// newMetadataApp, which retries with a fresh port on EADDRINUSE.

const (
	// raftPortProbes bounds the attempts to get a port not yet handed out.
	raftPortProbes = 100
	// raftBindAttempts bounds the attempts to start a metadata node whose
	// raft port was taken in the meantime.
	raftBindAttempts = 5
)

var (
	raftPortsMu sync.Mutex
	raftPorts   = map[int]bool{} // ports handed out by this process
)

func nextRaftAddr() string {
	raftPortsMu.Lock()
	defer raftPortsMu.Unlock()
	for range raftPortProbes {
		l, err := net.Listen("tcp4", "0.0.0.0:0")
		if err != nil {
			panic(fmt.Sprintf("testutil: probe a free raft port: %v", err))
		}
		port := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		if !raftPorts[port] {
			raftPorts[port] = true
			return fmt.Sprintf("127.0.0.1:%d", port)
		}
	}
	panic(fmt.Sprintf("testutil: no fresh raft port after %d probes", raftPortProbes))
}

// NextRaftAddr returns a 127.0.0.1 address whose port was free on every
// interface when probed and is never handed out twice by this process.
// Prefer NewMetadataApp to start a node on it: it retries with a fresh port
// if the port was taken before the raft transport bound it.
func NextRaftAddr() string {
	return nextRaftAddr()
}

// withPort returns hostPort with its port replaced by port's.
func withPort(hostPort, port string) string {
	host, _, err := net.SplitHostPort(hostPort)
	if err != nil {
		return hostPort
	}
	return net.JoinHostPort(host, port)
}

// newMetadataApp builds a metadata node from cfg. When its raft port turns
// out to be taken (EADDRINUSE), it moves the raft address, and the raft
// advertise address if set, to a fresh port and tries again. The returned
// app's Config holds the addresses it bound.
func newMetadataApp(cfg metadata.NodeConfig, appOpts ...metadata.AppOption) (*metadata.MetadataApp, error) {
	var err error
	for range raftBindAttempts {
		var app *metadata.MetadataApp
		app, err = metadata.NewMetadataApp(cfg, appOpts...)
		if !errors.Is(err, syscall.EADDRINUSE) {
			return app, err
		}
		_, port, splitErr := net.SplitHostPort(nextRaftAddr())
		if splitErr != nil {
			return nil, splitErr
		}
		cfg.RaftAddr = withPort(cfg.RaftAddr, port)
		if cfg.RaftAdvertise != "" {
			cfg.RaftAdvertise = withPort(cfg.RaftAdvertise, port)
		}
	}
	return nil, fmt.Errorf("raft port still in use after %d attempts: %w", raftBindAttempts, err)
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

// ForMetaNode applies opts to metadata node i of a StartMultiMetadataCluster
// (node ID meta-test-<i+1>) only.
func ForMetaNode(i int, opts ...MetaOption) MetaOption {
	id := fmt.Sprintf("meta-test-%d", i+1)
	return func(c *metadata.NodeConfig) {
		if c.NodeID != id {
			return
		}
		for _, opt := range opts {
			opt(c)
		}
	}
}

// pendingAppOpts collects the app options WithMetaAppOptions adds to a
// config while a cluster constructor applies its MetaOptions to it (see
// applyMetaOptions).
var (
	pendingAppOptsMu sync.Mutex
	pendingAppOpts   = map[*metadata.NodeConfig]*[]metadata.AppOption{}
)

// applyMetaOptions applies opts to cfg and returns the app options that
// WithMetaAppOptions among them added for this node.
func applyMetaOptions(cfg *metadata.NodeConfig, opts []MetaOption) []metadata.AppOption {
	var appOpts []metadata.AppOption
	pendingAppOptsMu.Lock()
	pendingAppOpts[cfg] = &appOpts
	pendingAppOptsMu.Unlock()
	defer func() {
		pendingAppOptsMu.Lock()
		delete(pendingAppOpts, cfg)
		pendingAppOptsMu.Unlock()
	}()
	for _, opt := range opts {
		opt(cfg)
	}
	return appOpts
}

// WithMetaAppOptions passes opts (for example metadata.WithRaftStreamLayer
// or metadata.WithGRPCServerOptions) to metadata.NewMetadataApp. Combine
// with ForMetaNode to give one node its own. It takes effect only in
// StartMultiMetadataCluster and StartFullClusterWith; elsewhere (for
// example BuildMetaConfig) it does nothing.
func WithMetaAppOptions(opts ...metadata.AppOption) MetaOption {
	return func(c *metadata.NodeConfig) {
		pendingAppOptsMu.Lock()
		defer pendingAppOptsMu.Unlock()
		if p, ok := pendingAppOpts[c]; ok {
			*p = append(*p, opts...)
		}
	}
}

// WithMetaLocation sets the metadata node's location, as DFS_ZONE,
// DFS_REGION and DFS_GEO would. Combine with ForMetaNode to place one node
// only.
func WithMetaLocation(loc topology.Location) MetaOption {
	return func(c *metadata.NodeConfig) {
		c.Location = loc
	}
}

// StorageSetup is how one storage node of a test cluster is built.
type StorageSetup struct {
	// Index is the node's position in the cluster (storage-<Index>).
	Index int
	// Config is the node's config, adjustable before the node is built.
	Config *storage.StorageNodeConfig
	// CapacityBytes caps the node's disk store. It steers placement, which
	// prefers the nodes with the most free space.
	CapacityBytes uint64
	// NodeOptions are passed to storage.NewStorageNode.
	NodeOptions []storage.NodeOption
	// DialOptions are added to both of the node's gRPC clients: its
	// metadata client and its PeerDialer.
	DialOptions []grpc.DialOption
}

// StorageOption adjusts a storage node before it is built.
type StorageOption func(*StorageSetup)

// defaultStorageCapacity is a test storage node's disk store capacity.
const defaultStorageCapacity = 256 * 1024 * 1024

// ForStorageNode applies opts to storage node i only.
func ForStorageNode(i int, opts ...StorageOption) StorageOption {
	return func(s *StorageSetup) {
		if s.Index != i {
			return
		}
		for _, opt := range opts {
			opt(s)
		}
	}
}

// WithStorageServerOptions adds gRPC server options (for example
// interceptors) to the storage node.
func WithStorageServerOptions(o ...grpc.ServerOption) StorageOption {
	return func(s *StorageSetup) {
		s.NodeOptions = append(s.NodeOptions, storage.WithServerOptions(o...))
	}
}

// WithStorageDialOptions adds gRPC dial options (for example interceptors)
// to the storage node's metadata client and PeerDialer.
func WithStorageDialOptions(o ...grpc.DialOption) StorageOption {
	return func(s *StorageSetup) {
		s.DialOptions = append(s.DialOptions, o...)
	}
}

// WithStorageCapacity caps the storage node's disk store at bytes. Combine
// with ForStorageNode to give nodes different capacities and so fix the
// order in which placement picks them.
func WithStorageCapacity(bytes uint64) StorageOption {
	return func(s *StorageSetup) {
		s.CapacityBytes = bytes
	}
}

// WithStorageLocation sets the storage node's location, as DFS_ZONE,
// DFS_REGION and DFS_GEO would. Combine with ForStorageNode to place one
// node only.
func WithStorageLocation(loc topology.Location) StorageOption {
	return func(s *StorageSetup) {
		s.Config.Location = loc
	}
}

// FailWriteChunkOnce returns a stream interceptor that breaks the first
// WriteChunk stream it sees: once the stream has received afterPackets data
// packets (the header does not count), its next RecvMsg fails with
// codes.Unavailable, as if the upstream connection had dropped. Every later
// stream, and every other method, passes through.
func FailWriteChunkOnce(afterPackets int) grpc.StreamServerInterceptor {
	var used atomic.Bool
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info.FullMethod != pb_storage.StorageService_WriteChunk_FullMethodName || !used.CompareAndSwap(false, true) {
			return handler(srv, ss)
		}
		return handler(srv, &failingWriteStream{ServerStream: ss, after: afterPackets})
	}
}

// failingWriteStream fails RecvMsg once after data packets went through.
type failingWriteStream struct {
	grpc.ServerStream
	after int
	seen  int
}

func (f *failingWriteStream) RecvMsg(m any) error {
	if f.seen >= f.after {
		return status.Errorf(codes.Unavailable, "injected failure after %d data packets", f.seen)
	}
	err := f.ServerStream.RecvMsg(m)
	if p, ok := m.(*pb_storage.WritePacket); ok && err == nil && p.GetData() != nil {
		f.seen++
	}
	return err
}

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
func FastStorage(s *StorageSetup) {
	s.Config.HeartbeatInterval = 200 * time.Millisecond
	s.Config.FullBlockReportInterval = 1 * time.Second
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
	nodeID    string      // set by start
	store     store.Store // the current incarnation's disk store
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

	app, err := newMetadataApp(metaCfg)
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

// Store returns the disk store of storage node i (its current incarnation).
func (c *TestCluster) Store(i int) store.Store {
	return c.storageSpecs[i].store
}

// NodeID returns the node ID of storage node i.
func (c *TestCluster) NodeID(i int) string {
	return c.storageSpecs[i].nodeID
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

	// appOpts[i] are node i's app options, kept for RestartMetaNode;
	// stopped[i] reports node i stopped by StopMetaNode.
	appOpts [][]metadata.AppOption
	stopped []bool
}

func (m *MultiMetaCluster) Shutdown() {
	for _, conn := range m.Conns {
		_ = conn.Close()
	}
	for i, app := range m.Apps {
		if m.isStopped(i) {
			continue
		}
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

	// Build the bootstrap node (index 0) last: only its PeerAddrs matter,
	// as they form the cluster's initial configuration, so it must see the
	// final address of every peer, including any that newMetadataApp moved
	// to a fresh port.
	mc.Apps = make([]*metadata.MetadataApp, numNodes)
	mc.appOpts = make([][]metadata.AppOption, numNodes)
	mc.stopped = make([]bool, numNodes)
	for i := numNodes - 1; i >= 0; i-- {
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
		appOpts := applyMetaOptions(&metaCfg, metaOpts)

		app, err := newMetadataApp(metaCfg, appOpts...)
		if err != nil {
			t.Fatalf("NewMetadataApp %d: %v", i, err)
		}
		mc.appOpts[i] = appOpts
		raftAddrs[nodeID] = app.Config.RaftAdvertiseAddr()
		mc.Apps[i] = app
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

// LeaderIndex returns the index of the running node that is raft leader,
// or -1 if there is none.
func (m *MultiMetaCluster) LeaderIndex() int {
	for i := range m.Apps {
		if m.IsLeader(i) {
			return i
		}
	}
	return -1
}

// FollowerIndices returns the indices of the running nodes that are not
// leader.
func (m *MultiMetaCluster) FollowerIndices() []int {
	leader := m.LeaderIndex()
	var followers []int
	for i := range m.Apps {
		if i != leader && !m.isStopped(i) {
			followers = append(followers, i)
		}
	}
	return followers
}

// IsLeader reports whether node i is running and believes it is the raft
// leader.
func (m *MultiMetaCluster) IsLeader(i int) bool {
	if m.isStopped(i) {
		return false
	}
	leaderAddr := m.Apps[i].LeaderRaftAddr()
	return leaderAddr != "" && leaderAddr == m.Apps[i].Config.RaftAdvertiseAddr()
}

// Running reports whether node i is running (not stopped by StopMetaNode).
func (m *MultiMetaCluster) Running(i int) bool { return !m.isStopped(i) }

func (m *MultiMetaCluster) isStopped(i int) bool {
	return i < len(m.stopped) && m.stopped[i]
}

// StopMetaNode shuts metadata node i down, keeping its raft dir, so
// RestartMetaNode can bring it back. Its client connection stays open (and
// fails) until then. Stopping a stopped node does nothing.
func (m *MultiMetaCluster) StopMetaNode(i int) {
	if m.isStopped(i) {
		return
	}
	_ = m.Apps[i].Shutdown(context.Background())
	m.stopped[i] = true
}

// RestartMetaNode starts a fresh app for metadata node i, stopping it first
// if it is running, on the same raft dir, raft address and app options. It
// rejoins the raft group from its persisted state. It serves gRPC on its
// previous address when that is still free, so the seed lists of storage
// nodes and clients stay valid; otherwise on a new port. Addrs[i], Conns[i]
// and Clients[i] are updated either way.
func (m *MultiMetaCluster) RestartMetaNode(t TB, i int) {
	t.Helper()
	m.StopMetaNode(i)

	cfg := *m.Apps[i].Config
	prevGRPC := m.Addrs[i]
	app, err := m.startMetaApp(cfg, prevGRPC, i)
	if errors.Is(err, syscall.EADDRINUSE) {
		t.Logf("metadata node %q: gRPC address %s taken, restarting on a new port", cfg.NodeID, prevGRPC)
		app, err = m.startMetaApp(cfg, "127.0.0.1:0", i)
	}
	if err != nil {
		t.Fatalf("restart metadata node %d: %v", i, err)
	}

	conn, client, err := DialMeta(app.BoundGRPCAddr())
	if err != nil {
		_ = app.Shutdown(context.Background())
		t.Fatalf("restart metadata node %d: %v", i, err)
	}
	_ = m.Conns[i].Close()
	m.Apps[i], m.Addrs[i], m.Conns[i], m.Clients[i] = app, app.BoundGRPCAddr(), conn, client
	m.stopped[i] = false
	t.Logf("metadata node %q restarted: gRPC on %s raft on %s", cfg.NodeID, m.Addrs[i], cfg.RaftAdvertiseAddr())
}

// startMetaApp builds and runs node i's app from cfg with gRPC on grpcAddr.
// The raft port and, when grpcAddr names a port, the gRPC port were just
// released; it retries briefly in case the old listeners' close has not
// settled, and returns an EADDRINUSE error if a port stays taken. The raft
// address never moves.
func (m *MultiMetaCluster) startMetaApp(cfg metadata.NodeConfig, grpcAddr string, i int) (*metadata.MetadataApp, error) {
	cfg.GRPCAddr = grpcAddr
	deadline := time.Now().Add(5 * time.Second)
	for {
		app, err := metadata.NewMetadataApp(cfg, m.appOpts[i]...)
		if err == nil {
			if err = app.Run(context.Background()); err != nil {
				_ = app.Shutdown(context.Background())
				err = fmt.Errorf("run: %w", err)
			}
		}
		if err == nil {
			return app, nil
		}
		if !errors.Is(err, syscall.EADDRINUSE) || time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// FullCluster — N metadata + N storage (for client SDK E2E tests)
// ---------------------------------------------------------------------------

type FullCluster struct {
	MetaCluster *MultiMetaCluster

	StorageNodes []*storage.StorageNode
	StorageAddrs []string
	storageSpecs []*storageSpec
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
		spec := &storageSpec{index: i, dir: t.TempDir(), metaAddrs: metaAddrs, rf: nStorage, opts: o.Storage}
		node, addr := spec.start(t, logger, &fc.cleanups)
		fc.storageSpecs = append(fc.storageSpecs, spec)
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

// StopStorageNode stops storage node i, keeping its data directory, so
// RestartStorageNode can bring it back. It does not deregister the node.
// Stopping a stopped node does nothing.
func (fc *FullCluster) StopStorageNode(i int) {
	fc.StorageNodes[i].Stop()
}

// RestartStorageNode stops storage node i (if still running) and starts it
// again on the same data directory and options, so it keeps its node ID
// and chunks. The restarted node listens on a new address; StorageNodes[i]
// and StorageAddrs[i] are updated to match.
func (fc *FullCluster) RestartStorageNode(t TB, i int) {
	t.Helper()
	fc.StorageNodes[i].Stop()
	node, addr := fc.storageSpecs[i].restart(t, &fc.cleanups)
	fc.StorageNodes[i] = node
	fc.StorageAddrs[i] = addr
}

// Store returns the disk store of storage node i (its current incarnation).
func (fc *FullCluster) Store(i int) store.Store {
	return fc.storageSpecs[i].store
}

// NodeID returns the node ID of storage node i.
func (fc *FullCluster) NodeID(i int) string {
	return fc.storageSpecs[i].nodeID
}

// StorageDir returns the data directory of storage node i.
func (fc *FullCluster) StorageDir(i int) string {
	return fc.storageSpecs[i].dir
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
	setup := &StorageSetup{Index: i, Config: &cfg, CapacityBytes: defaultStorageCapacity}
	for _, opt := range s.opts {
		opt(setup)
	}

	journal := service.NewJournal()
	ds, err := store.NewDiskStore(
		store.WithChecksumStore(cs),
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(setup.CapacityBytes),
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
	mc, err := metaclient.NewMetadataClient(metaAddrs, rp, 10*time.Second, setup.DialOptions...)
	if err != nil {
		t.Fatalf("metaclient %d: %v", i, err)
	}

	nodeOpts := setup.NodeOptions
	if len(setup.DialOptions) > 0 {
		nodeOpts = append(slices.Clone(nodeOpts), storage.WithDialOptions(setup.DialOptions...))
	}
	node, err := storage.NewStorageNode(cfg, logger, ds, mc, journal, nodeOpts...)
	if err != nil {
		t.Fatalf("NewStorageNode %d: %v", i, err)
	}
	if err := node.Start(); err != nil {
		t.Fatalf("StorageNode.Start %d: %v", i, err)
	}

	s.nodeID, s.store = nodeID, ds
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
// If the raft port was taken since it was allocated, it retries on a fresh
// port; the app's Config holds the address it bound.
func NewMetadataApp(cfg metadata.NodeConfig) (*metadata.MetadataApp, error) {
	return newMetadataApp(cfg)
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
