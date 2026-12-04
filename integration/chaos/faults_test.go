//go:build chaos || integration

package chaos

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// startHealthServer serves the gRPC health service (a Heartbeat-like
// unary call, plus the Watch stream) over bufconn with serverOpts, and
// returns a client for it dialled with dialOpts.
func startHealthServer(t *testing.T, serverOpts []grpc.ServerOption, dialOpts []grpc.DialOption) healthpb.HealthClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(serverOpts...)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	opts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
	}, dialOpts...)
	conn, err := grpc.NewClient("passthrough:///bufconn", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return healthpb.NewHealthClient(conn)
}

func check(c healthpb.HealthClient) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.Check(ctx, &healthpb.HealthCheckRequest{})
	return err
}

// watchFirst opens a Watch stream and reads its first message.
func watchFirst(c healthpb.HealthClient) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		return err
	}
	_, err = stream.Recv()
	return err
}

func TestSwitch_IsolateBlocksRPCs(t *testing.T) {
	t.Run("server side", func(t *testing.T) {
		sw := NewSwitch("server")
		c := startHealthServer(t, sw.ServerOptions(), nil)
		require.NoError(t, check(c))
		require.NoError(t, watchFirst(c))

		sw.SetIsolated(true)
		assert.True(t, sw.Isolated())
		assert.Equal(t, codes.Unavailable, status.Code(check(c)))
		assert.Equal(t, codes.Unavailable, status.Code(watchFirst(c)))

		sw.SetIsolated(false)
		require.NoError(t, check(c))
		require.NoError(t, watchFirst(c))
	})
	t.Run("client side", func(t *testing.T) {
		sw := NewSwitch("client")
		c := startHealthServer(t, nil, sw.DialOptions())
		require.NoError(t, check(c))

		sw.SetIsolated(true)
		assert.Equal(t, codes.Unavailable, status.Code(check(c)))
		assert.Equal(t, codes.Unavailable, status.Code(watchFirst(c)))

		sw.SetIsolated(false)
		require.NoError(t, check(c))
		require.NoError(t, watchFirst(c))
	})
}

// tcpLayer is a minimal TCP raft.StreamLayer for testing the wrapper.
type tcpLayer struct{ net.Listener }

func (l tcpLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(addr), timeout)
}

func TestSwitch_IsolateCutsRaftStreams(t *testing.T) {
	newLayer := func(sw *Switch) raft.StreamLayer {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		l := sw.WrapStreamLayer(tcpLayer{lis})
		t.Cleanup(func() { _ = l.Close() })
		return l
	}
	swA, swB := NewSwitch("a"), NewSwitch("b")
	a, b := newLayer(swA), newLayer(swB)

	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := b.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	dial := func() (net.Conn, error) { return a.Dial(raft.ServerAddress(b.Addr().String()), time.Second) }

	// Open conns flow both ways.
	out, err := dial()
	require.NoError(t, err)
	in := <-accepted
	_, err = out.Write([]byte("x"))
	require.NoError(t, err)
	buf := make([]byte, 1)
	_, err = io.ReadFull(in, buf)
	require.NoError(t, err)

	// Isolating b closes its accepted conn, so a's end sees EOF, and b
	// closes new conns at once.
	swB.SetIsolated(true)
	require.NoError(t, out.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err = out.Read(buf)
	require.Error(t, err)
	assert.False(t, isTimeout(err), "b's accepted conn was not closed: %v", err)
	late, err := dial()
	require.NoError(t, err, "TCP connect itself still succeeds")
	require.NoError(t, late.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err = late.Read(buf)
	require.Error(t, err)
	assert.False(t, isTimeout(err), "isolated b kept an accepted conn: %v", err)
	swB.SetIsolated(false)

	// Isolating a closes its dialled conn and fails new dials.
	out, err = dial()
	require.NoError(t, err)
	in = <-accepted
	swA.SetIsolated(true)
	_, err = out.Write([]byte("x"))
	require.Error(t, err, "a's dialled conn was not closed")
	_, err = dial()
	require.Error(t, err)
	swA.SetIsolated(false)
	_ = in.Close()

	out, err = dial()
	require.NoError(t, err)
	_ = out.Close()
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func TestSwitch_DelayAddsLatency(t *testing.T) {
	const d = 150 * time.Millisecond
	measure := func(c healthpb.HealthClient) time.Duration {
		start := time.Now()
		require.NoError(t, check(c))
		return time.Since(start)
	}
	t.Run("server side", func(t *testing.T) {
		sw := NewSwitch("server")
		c := startHealthServer(t, sw.ServerOptions(), nil)
		require.NoError(t, check(c)) // connect first
		sw.SetDelay(d)
		assert.Equal(t, d, sw.Delay())
		assert.GreaterOrEqual(t, measure(c), d)
		sw.SetDelay(0)
		assert.Less(t, measure(c), d)
	})
	t.Run("client side", func(t *testing.T) {
		sw := NewSwitch("client")
		c := startHealthServer(t, nil, sw.DialOptions())
		require.NoError(t, check(c))
		sw.SetDelay(d)
		assert.GreaterOrEqual(t, measure(c), d)
		sw.SetDelay(0)
		assert.Less(t, measure(c), d)
	})
}

func newTestInjector(t *testing.T, c *Cluster) *Injector {
	return NewInjector(c, rand.New(rand.NewPCG(1, 0x5eed)), t.Logf)
}

func waitLeader(t *testing.T, c *Cluster, not int) int {
	t.Helper()
	leader := -1
	require.Eventually(t, func() bool {
		leader = c.LeaderIndex()
		return leader >= 0 && leader != not
	}, 30*time.Second, 50*time.Millisecond, "no metadata leader other than %d", not)
	return leader
}

func uploadBytes(t *testing.T, c *Cluster, name string, data []byte) string {
	t.Helper()
	client := c.NewClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := client.UploadReader(ctx, bytes.NewReader(data), int64(len(data)), name, nil)
	require.NoError(t, err)
	return res.FileID
}

func TestIsolateLeader_NewLeaderElected(t *testing.T) {
	c := StartCluster(t, 1)
	in := newTestInjector(t, c)
	mc := c.Full.MetaCluster

	old := waitLeader(t, c, -1)
	require.NoError(t, in.Isolate("meta", old))

	// The gRPC hook is live: the isolated node refuses calls.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := mc.Clients[old].StatFile(ctx, &pb_meta.StatFileRequest{FileName: "x"})
	cancel()
	require.Equal(t, codes.Unavailable, status.Code(err), "isolated node served: %v", err)

	// The raft hook is live: the others elect a new leader, and the old one
	// steps down.
	newLeader := waitLeader(t, c, old)
	assert.Equal(t, newLeader, in.LeaderIndex())
	require.Eventually(t, func() bool { return !mc.IsLeader(old) },
		30*time.Second, 50*time.Millisecond, "isolated leader never stepped down")

	// The cluster still takes writes.
	uploadBytes(t, c, "chaos/test/after-isolate", []byte("hello"))

	require.NoError(t, in.Heal("meta", old))
	require.NoError(t, in.Heal("meta", old), "Heal is idempotent")
	want := mc.Apps[newLeader].Config.RaftAdvertiseAddr()
	require.Eventually(t, func() bool { return mc.Apps[old].LeaderRaftAddr() == want },
		30*time.Second, 50*time.Millisecond, "healed node never followed the new leader")
}

func TestFlipByte_DownloadStillCorrect(t *testing.T) {
	c := StartCluster(t, 1)
	in := newTestInjector(t, c)

	// One chunk, so each node holding it holds nothing else.
	data := make([]byte, 100<<10)
	rng := rand.New(rand.NewPCG(1, 0x5eed))
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	want := sha256.Sum256(data)
	const name = "chaos/test/flip"
	fileID := uploadBytes(t, c, name, data)

	// Corrupt the replica a download reads first.
	leader := waitLeader(t, c, -1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := c.Full.MetaCluster.Clients[leader].GetFile(ctx, &pb_meta.GetFileRequest{FileId: fileID})
	require.NoError(t, err)
	require.Len(t, resp.GetChunks(), 1)
	chunk := resp.GetChunks()[0]
	require.NotEmpty(t, chunk.GetReplicas())
	idx := slices.Index(c.StorageAddrs(), chunk.GetReplicas()[0])
	require.GreaterOrEqual(t, idx, 0, "replica %s is not a storage node", chunk.GetReplicas()[0])

	chunkID, err := in.FlipByte(idx)
	require.NoError(t, err)
	require.Equal(t, chunk.GetChunkId(), chunkID)
	_, err = c.Store(idx).Verify(chunkID)
	require.Error(t, err, "the byte flip left the chunk intact")

	client := c.NewClient(t)
	out := filepath.Join(t.TempDir(), "out")
	_, err = client.Download(ctx, name, out, nil)
	require.NoError(t, err)
	got, err := os.ReadFile(out)
	require.NoError(t, err)
	require.Equal(t, want, sha256.Sum256(got))
}

func TestInjector_BoundsConcurrentFaults(t *testing.T) {
	c := StartCluster(t, 1)
	in := newTestInjector(t, c)
	leader := waitLeader(t, c, -1)
	var followers []int
	for i := range NumMeta {
		if i != leader {
			followers = append(followers, i)
		}
	}
	f0, f1 := followers[0], followers[1]

	// The test reads cluster state while actions run, as a fault loop in
	// the background would; the race detector checks the locking.
	stop := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				_, _, _ = in.LeaderIndex(), c.MetaAddrs(), c.StorageAddrs()
				_, _ = c.Store(1).List()
			}
		}
	}()
	defer func() { close(stop); <-readerDone }()

	// Metadata: at most one node down or isolated.
	require.NoError(t, in.Isolate("meta", f0))
	require.ErrorIs(t, in.Isolate("meta", f1), ErrFaultBudget)
	require.ErrorIs(t, in.KillMeta(f1), ErrFaultBudget)
	require.NoError(t, in.KillMeta(f0), "the same node may also be killed")
	require.NoError(t, in.Heal("meta", f0))
	require.ErrorIs(t, in.Isolate("meta", f1), ErrFaultBudget, "f0 is still down")
	require.NoError(t, in.RestartMeta(f0))
	require.NoError(t, in.Isolate("meta", f1))
	require.NoError(t, in.Heal("meta", f1))
	require.NoError(t, in.Heal("meta", f1), "Heal is idempotent")
	require.NoError(t, in.Heal("meta", f0), "Heal of a healthy node is a no-op")

	// Storage: at most two nodes down or isolated.
	require.NoError(t, in.Isolate("storage", 0))
	require.NoError(t, in.KillStorage(1))
	require.ErrorIs(t, in.Isolate("storage", 2), ErrFaultBudget)
	require.ErrorIs(t, in.KillStorage(3), ErrFaultBudget)
	require.NoError(t, in.SlowLink("storage", 3, 10*time.Millisecond), "a slow link is not a fault")
	require.NoError(t, in.RestartStorage(1))
	require.NoError(t, in.Isolate("storage", 2))
	require.NoError(t, in.Heal("storage", 0))
	require.NoError(t, in.Heal("storage", 2))
	require.NoError(t, in.Heal("storage", 3))
	assert.Zero(t, c.Storage[3].Delay(), "Heal clears a slow link")
	assert.ElementsMatch(t, []int{f0, f1}, in.EverFaulted("meta"))
	assert.Equal(t, []int{0, 1, 2}, in.EverFaulted("storage"), "refused and slow-link targets do not count")

	// Bad arguments.
	require.Error(t, in.Isolate("disk", 0))
	require.Error(t, in.Isolate("storage", NumStorage))

	// The restarted nodes serve again: a write needs 2 of 3 replicas and a
	// metadata majority.
	waitLeader(t, c, -1)
	uploadBytes(t, c, "chaos/test/after-faults", []byte("ok"))
}

func TestFlipOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	preferred := map[string]bool{"p1": true, "p2": true, "p3": true}
	flipped := map[string]bool{"p3": true, "w2": true}
	for range 20 {
		got := flipOrder([]string{"w1", "p1", "w2", "p3", "p2", "w3"}, preferred, flipped, rng)
		require.Len(t, got, 5, "a preferred chunk already flipped is never tried again")
		assert.ElementsMatch(t, []string{"p1", "p2"}, got[:2], "unflipped preferred chunks first")
		assert.ElementsMatch(t, []string{"w1", "w2", "w3"}, got[2:], "then the others, flipped or not")
	}
	// No preferred chunk on the node: the others, in a random order.
	got := flipOrder([]string{"w1", "w2"}, preferred, flipped, rng)
	assert.ElementsMatch(t, []string{"w1", "w2"}, got)
	// Only flipped preferred chunks: nothing to flip.
	assert.Empty(t, flipOrder([]string{"p3"}, preferred, flipped, rng))
}

func TestPickFlipNode(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	seen := map[int]bool{}
	for range 50 {
		i := pickFlipNode([]int{1, 3}, rng)
		assert.Contains(t, []int{1, 3}, i, "a node holding a preferred chunk")
		seen[i] = true
	}
	assert.Len(t, seen, 2, "any of them")
	for range 50 {
		i := pickFlipNode(nil, rng)
		assert.True(t, i >= 0 && i < NumStorage, "no holder: any node, got %d", i)
	}
}
