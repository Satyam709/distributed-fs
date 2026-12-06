//go:build chaos || integration

// Package chaos is an in-process chaos harness: it runs a DFS cluster whose
// nodes carry fault hooks (see Switch), injects seeded faults into it (see
// Injector) and checks the cluster's guarantees afterwards.
package chaos

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/satyam709/distributed-fs/client/dfsclient"
	testutil "github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/metadata"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/storage/store"
)

// Chaos cluster shape.
const (
	NumMeta           = 3
	NumStorage        = 5
	ReplicationFactor = 3
	MinWriteReplicas  = 2
	// ChunkSize is the clients' chunk size: small, so files span several
	// chunks.
	ChunkSize = 128 << 10
	// UploadLeaseTTL is the metadata nodes' upload lease, counted from an
	// upload's last activity: just over OpTimeout. No upload a worker is
	// still waiting for expires (its CreateFile was stamped after the Put
	// began, and the Put gives up OpTimeout after that), yet uploads that
	// faults cut short are collected soon: their chunks stop being
	// allocated well within the convergence deadline, and their names
	// can be Put again during the run (see NameReuseDelay). The default,
	// an hour, would do neither. (Ruling R17: 11 s; the reuse delay is
	// derived from the running nodes' config, not from this constant.)
	UploadLeaseTTL = OpTimeout + time.Second
	// GCInterval is how often the leader collects expired uploads.
	GCInterval = time.Second
	// reuseMargin pads NameReuseDelay. The collector runs on the leader
	// only, and a leader isolated or killed for up to maxHealAfter (3 s)
	// delays it by as much. A Put that still meets a reservation is
	// harmless: its NameTaken is dropped (see Worker).
	reuseMargin = 3 * time.Second
)

// Cluster is a FullCluster whose every node has a Switch: Meta[i] guards
// metadata node i (its gRPC server, its own outgoing gRPC and its raft
// transport), Storage[i] storage node i (its gRPC server and its outgoing
// gRPC to the metadata cluster and its peers).
//
// Restarting a node changes Full's per-node fields, so read them through
// Cluster's methods, which share a lock with the Injector's actions, when
// an Injector may run concurrently.
type Cluster struct {
	Full    *testutil.FullCluster
	Meta    []*Switch
	Storage []*Switch

	// mu guards Full's per-node state against concurrent restarts.
	mu sync.Mutex

	// fsmMu guards fsms, the running metadata nodes' FSMs as RunningMetaFSMs
	// last read them.
	fsmMu sync.Mutex
	fsms  map[int]*fsm.MetadataFSM
}

// StartCluster starts NumMeta metadata nodes and NumStorage storage nodes
// (RF ReplicationFactor, W MinWriteReplicas, FastLiveness and FastStorage
// timings), each behind its own Switch. The cluster itself is not random;
// seed is logged so a run's output names it. The cluster shuts down at the
// end of the test.
func StartCluster(t testutil.TB, seed uint64) *Cluster {
	t.Helper()
	c := &Cluster{}

	opts := testutil.FullClusterOptions{
		Meta: []testutil.MetaOption{
			testutil.FastLiveness,
			func(cfg *metadata.NodeConfig) {
				cfg.ReplicationFactor = ReplicationFactor
				cfg.MinWriteReplicas = MinWriteReplicas
				cfg.UploadLeaseTTL = UploadLeaseTTL
				cfg.GCInterval = GCInterval
			},
		},
		Storage: []testutil.StorageOption{testutil.FastStorage},
	}
	for i := range NumMeta {
		sw := NewSwitch(fmt.Sprintf("%s-%d", metaKind, i))
		c.Meta = append(c.Meta, sw)
		opts.Meta = append(opts.Meta, testutil.ForMetaNode(i, testutil.WithMetaAppOptions(
			metadata.WithRaftStreamLayer(sw.WrapStreamLayer),
			metadata.WithGRPCServerOptions(sw.ServerOptions()...),
			metadata.WithGRPCDialOptions(sw.DialOptions()...),
		)))
	}
	for i := range NumStorage {
		sw := NewSwitch(fmt.Sprintf("%s-%d", storageKind, i))
		c.Storage = append(c.Storage, sw)
		opts.Storage = append(opts.Storage, testutil.ForStorageNode(i,
			testutil.WithStorageServerOptions(sw.ServerOptions()...),
			testutil.WithStorageDialOptions(sw.DialOptions()...),
		))
	}

	t.Logf("chaos cluster: seed %d, %d metadata + %d storage nodes", seed, NumMeta, NumStorage)
	c.Full = testutil.StartFullClusterWith(t, NumMeta, NumStorage, opts)
	t.Cleanup(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.Full.Shutdown()
	})
	return c
}

// LeaderIndex returns the index of the running, non-isolated metadata node
// that believes it is raft leader, or -1 if there is none. An isolated node
// is skipped: it may still believe it leads until its lease runs out, but
// it can serve no one.
func (c *Cluster) LeaderIndex() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.Meta {
		if !c.Meta[i].Isolated() && c.Full.MetaCluster.IsLeader(i) {
			return i
		}
	}
	return -1
}

// LeaderFSM returns the FSM of the metadata node LeaderIndex names, or nil
// if there is no leader.
func (c *Cluster) LeaderFSM() *fsm.MetadataFSM {
	i := c.LeaderIndex()
	if i < 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Full.MetaCluster.Apps[i].FSM
}

// RunningMetaFSMs returns the FSMs of the running, unisolated metadata
// nodes. Every such FSM holds only committed entries, so a sampler sees
// the cluster's committed state through any of them, leader or not. It
// never waits on a restart in progress, which holds the cluster lock for
// seconds: it then uses the running nodes as it last saw them (a node
// being restarted was stopped, and is not among them).
func (c *Cluster) RunningMetaFSMs() []*fsm.MetadataFSM {
	c.fsmMu.Lock()
	defer c.fsmMu.Unlock()
	if c.mu.TryLock() {
		c.fsms = map[int]*fsm.MetadataFSM{}
		for i, app := range c.Full.MetaCluster.Apps {
			if app != nil && c.Full.MetaCluster.Running(i) {
				c.fsms[i] = app.FSM
			}
		}
		c.mu.Unlock()
	}
	var out []*fsm.MetadataFSM
	for _, i := range slices.Sorted(maps.Keys(c.fsms)) {
		if !c.Meta[i].Isolated() {
			out = append(out, c.fsms[i])
		}
	}
	return out
}

// NameReuseDelay is how long after a failed Put its name may be Put
// again: the upload lease plus a collector sweep, as the metadata nodes
// are configured, plus reuseMargin. By then the failed upload's
// reservation of the name is normally gone.
func (c *Cluster) NameReuseDelay() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	var lease, sweep time.Duration
	for _, app := range c.Full.MetaCluster.Apps {
		if app != nil && app.Config != nil {
			lease, sweep = max(lease, app.Config.UploadLeaseTTL), max(sweep, app.Config.GCInterval)
		}
	}
	return lease + sweep + reuseMargin
}

// StorageAddr returns the gRPC address of storage node i (its current
// incarnation: a restart moves it).
func (c *Cluster) StorageAddr(i int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Full.StorageAddrs[i]
}

// StorageNodeID returns the node ID of storage node i.
func (c *Cluster) StorageNodeID(i int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Full.NodeID(i)
}

// MetaAddrs returns the metadata nodes' gRPC addresses.
func (c *Cluster) MetaAddrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.Full.MetaCluster.Addrs)
}

// StorageAddrs returns the storage nodes' gRPC addresses.
func (c *Cluster) StorageAddrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.Full.StorageAddrs)
}

// Store returns the disk store of storage node i.
func (c *Cluster) Store(i int) store.Store {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Full.Store(i)
}

// NewClient returns an SDK client of the cluster with ChunkSize chunks,
// closed at the end of the test.
func (c *Cluster) NewClient(t testutil.TB) *dfsclient.Client {
	t.Helper()
	dir := t.TempDir()
	client, err := dfsclient.New(
		dfsclient.WithMetadataAddrs(c.MetaAddrs()...),
		dfsclient.WithChunkSize(ChunkSize),
		dfsclient.WithManifestDir(filepath.Join(dir, "manifests")),
		dfsclient.WithOutputDir(filepath.Join(dir, "downloads")),
	)
	if err != nil {
		t.Fatalf("dfsclient.New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}
