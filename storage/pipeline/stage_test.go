package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	wire "github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/storage/chunk"
	"github.com/satyam709/distributed-fs/storage/replication"
	"github.com/satyam709/distributed-fs/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var _ Dialer = (*replication.PeerDialer)(nil)

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

func discardLogger() *logging.CLogger {
	return &logging.CLogger{Logger: slog.New(slog.DiscardHandler)}
}

// stageServer serves WriteChunk with a Stage.
type stageServer struct {
	pb.UnimplementedStorageServiceServer
	stage *Stage
}

func (s *stageServer) WriteChunk(stream grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck]) error {
	return s.stage.Serve(stream)
}

type testNode struct {
	id    string
	addr  string
	dir   string
	store store.Store
	reg   *Registry
	srv   *grpc.Server
}

type nodeOptions struct {
	window     int
	ackTimeout time.Duration
	capacity   uint64
	wrap       func(store.Store) store.Store
}

type nodeOption func(*nodeOptions)

func withWindow(n int) nodeOption               { return func(o *nodeOptions) { o.window = n } }
func withAckTimeout(d time.Duration) nodeOption { return func(o *nodeOptions) { o.ackTimeout = d } }
func withCapacity(b uint64) nodeOption          { return func(o *nodeOptions) { o.capacity = b } }
func withStoreWrap(f func(store.Store) store.Store) nodeOption {
	return func(o *nodeOptions) { o.wrap = f }
}

func newDiskStore(t *testing.T, dir string, capacity uint64) store.Store {
	t.Helper()
	cs, err := store.NewChecksumIndexBoltDB[[]byte](store.ByteCodec{}, store.WithDbPath[[]byte](dir))
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)
	ds, err := store.NewDiskStore(
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(capacity),
		store.WithChecksumStore(cs),
		store.WithDiskStoreLogger(discardLogger()),
	)
	require.NoError(t, err)
	_, err = ds.Recover()
	require.NoError(t, err)
	return ds
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return lis
}

// startNode runs a Stage behind a real gRPC server on 127.0.0.1:0.
func startNode(t *testing.T, id string, opts ...nodeOption) *testNode {
	t.Helper()
	o := nodeOptions{window: wire.DefaultWindow, ackTimeout: 5 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	dir := t.TempDir()
	s := newDiskStore(t, dir, o.capacity)
	if o.wrap != nil {
		s = o.wrap(s)
	}
	dialer := replication.NewPeerDialer()
	t.Cleanup(dialer.CloseAll)
	reg := NewRegistry()
	stage := NewStage(StageConfig{NodeID: id, Window: o.window, AckTimeout: o.ackTimeout}, s, dialer, reg, discardLogger())

	lis := listen(t)
	srv := grpc.NewServer()
	pb.RegisterStorageServiceServer(srv, &stageServer{stage: stage})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return &testNode{id: id, addr: lis.Addr().String(), dir: dir, store: s, reg: reg, srv: srv}
}

func startChain(t *testing.T, n int, opts ...nodeOption) []*testNode {
	t.Helper()
	nodes := make([]*testNode, n)
	for i := range nodes {
		nodes[i] = startNode(t, fmt.Sprintf("n%d", i+1), opts...)
	}
	return nodes
}

func chainOf(nodes []*testNode) []wire.Node {
	out := make([]wire.Node, len(nodes))
	for i, n := range nodes {
		out[i] = wire.Node{ID: n.id, Addr: n.addr}
	}
	return out
}

func dial(t *testing.T, addr string, opts ...grpc.DialOption) pb.StorageServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewStorageServiceClient(conn)
}

func payload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/251)
	}
	return b
}

func header(id string, gen uint64, data []byte) wire.Header {
	sum := sha256.Sum256(data)
	return wire.Header{ChunkID: id, FileID: "file", Generation: gen, Size: int64(len(data)), SHA256: sum[:]}
}

// longOpts gives the client an ack timeout well above every stage's, so
// that a stage's own timeout always fires first.
var longOpts = wire.Options{AckTimeout: 30 * time.Second}

// codesOf renders a Result's statuses as "id=CODE".
func codesOf(res wire.Result) []string {
	out := make([]string, len(res.Statuses))
	for i, s := range res.Statuses {
		out[i] = s.Node.ID + "=" + strings.TrimPrefix(s.Code.String(), "WRITE_STATUS_")
	}
	return out
}

func ackCodes(ack *pb.WriteAck) []string {
	out := make([]string, len(ack.GetStatuses()))
	for i, s := range ack.GetStatuses() {
		out[i] = s.GetNodeId() + "=" + strings.TrimPrefix(s.GetCode().String(), "WRITE_STATUS_")
	}
	return out
}

func tempFiles(t *testing.T, n *testNode) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(n.dir, "tmp"))
	require.NoError(t, err)
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names
}

// requireCleanedUp waits until every node has no temp file and no claim.
func requireCleanedUp(t *testing.T, within time.Duration, nodes ...*testNode) {
	t.Helper()
	for _, n := range nodes {
		require.Eventually(t, func() bool {
			return len(tempFiles(t, n)) == 0 && n.reg.Len() == 0
		}, within, 10*time.Millisecond, "node %s: temp files %v, claims %d", n.id, tempFiles(t, n), n.reg.Len())
	}
}

// ackRecorder is a client stream interceptor that records every ack the
// client receives.
type ackRecorder struct {
	mu    sync.Mutex
	times []time.Time
	acks  chan *pb.WriteAck
}

func newAckRecorder() *ackRecorder { return &ackRecorder{acks: make(chan *pb.WriteAck, 64)} }

func (a *ackRecorder) option() grpc.DialOption {
	return grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		cs, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, err
		}
		return &recordingStream{ClientStream: cs, rec: a}, nil
	})
}

func (a *ackRecorder) last() time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.times[len(a.times)-1]
}

// next waits for the next recorded ack.
func (a *ackRecorder) next(t *testing.T) *pb.WriteAck {
	t.Helper()
	select {
	case ack := <-a.acks:
		return ack
	case <-time.After(5 * time.Second):
		t.Fatal("no ack received")
		return nil
	}
}

type recordingStream struct {
	grpc.ClientStream
	rec *ackRecorder
}

func (s *recordingStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if ack, ok := m.(*pb.WriteAck); ok && err == nil {
		s.rec.mu.Lock()
		s.rec.times = append(s.rec.times, time.Now())
		s.rec.mu.Unlock()
		s.rec.acks <- ack
	}
	return err
}

// gatedSource yields its first packet at once and every later one only
// after open is called.
type gatedSource struct {
	src  wire.Source
	n    int
	gate chan struct{}
	open func()
}

func newGatedSource(t *testing.T, data []byte) *gatedSource {
	g := &gatedSource{src: wire.BytesSource(data), gate: make(chan struct{})}
	g.open = sync.OnceFunc(func() { close(g.gate) })
	t.Cleanup(g.open)
	return g
}

func (g *gatedSource) Next() ([]byte, bool, error) {
	if g.n > 0 {
		<-g.gate
	}
	g.n++
	return g.src.Next()
}

type sendResult struct {
	res wire.Result
	err error
}

func sendAsync(ctx context.Context, c pb.StorageServiceClient, chain []wire.Node, h wire.Header, src wire.Source, o wire.Options) <-chan sendResult {
	ch := make(chan sendResult, 1)
	go func() {
		res, err := wire.Send(ctx, c, chain, h, src, o)
		ch <- sendResult{res, err}
	}()
	return ch
}

func waitSend(t *testing.T, ch <-chan sendResult) sendResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("Send did not return")
		return sendResult{}
	}
}

// openRaw opens a WriteChunk stream to c and sends hdr.
func openRaw(t *testing.T, c pb.StorageServiceClient, hdr *pb.WriteHeader) grpc.BidiStreamingClient[pb.WritePacket, pb.WriteAck] {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream, err := c.WriteChunk(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&pb.WritePacket{Packet: &pb.WritePacket_Header{Header: hdr}}))
	return stream
}

func rawHeader(id string, gen uint64, data []byte, downstream ...*testNode) *pb.WriteHeader {
	sum := sha256.Sum256(data)
	ds := make([]*pb.NodeInfo, len(downstream))
	for i, n := range downstream {
		ds[i] = &pb.NodeInfo{NodeId: n.id, Address: n.addr}
	}
	return &pb.WriteHeader{ChunkId: id, FileId: "file", Generation: gen, Downstream: ds, ExpectedSize: int64(len(data)), ExpectedSha256: sum[:]}
}

func storeChunk(t *testing.T, s store.Store, id string, data []byte) {
	t.Helper()
	w, err := chunk.NewChunkWriter(id, s)
	require.NoError(t, err)
	require.NoError(t, w.Write(data))
	sum := sha256.Sum256(data)
	require.NoError(t, w.Finalize(sum[:]))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestStage_ThreeNodeChain(t *testing.T) {
	nodes := startChain(t, 3)
	client := dial(t, nodes[0].addr)
	for _, size := range []int{0, 1, 65536, 65537, 150 * 1024} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			data := payload(size)
			id := fmt.Sprintf("chunk-%d", size)
			h := header(id, 1, data)
			res, err := wire.Send(context.Background(), client, chainOf(nodes), h, wire.BytesSource(data), longOpts)
			require.NoError(t, err)
			require.NoError(t, res.Err())
			assert.Len(t, res.Confirmed(h.SHA256), 3)
			for _, n := range nodes {
				sum, err := n.store.Verify(id)
				require.NoError(t, err, n.id)
				assert.Equal(t, h.SHA256, sum, n.id)
				meta, err := n.store.Meta(id)
				require.NoError(t, err, n.id)
				assert.Equal(t, int64(size), meta.Size, n.id)
			}
			requireCleanedUp(t, 2*time.Second, nodes...)
		})
	}
}

// commitClock records when Commit returned.
type commitClock struct {
	store.Store
	mu sync.Mutex
	at time.Time
}

func (c *commitClock) Commit(source, id string, meta store.ChunkMeta) error {
	err := c.Store.Commit(source, id, meta)
	c.mu.Lock()
	c.at = time.Now()
	c.mu.Unlock()
	return err
}

func TestStage_FinalAckAfterCommit(t *testing.T) {
	var clock *commitClock
	n1 := startNode(t, "n1")
	n2 := startNode(t, "n2")
	n3 := startNode(t, "n3", withStoreWrap(func(s store.Store) store.Store {
		clock = &commitClock{Store: s}
		return clock
	}))
	rec := newAckRecorder()
	client := dial(t, n1.addr, rec.option())

	data := payload(100 * 1024)
	h := header("chunk-commit", 1, data)
	res, err := wire.Send(context.Background(), client, chainOf([]*testNode{n1, n2, n3}), h, wire.BytesSource(data), longOpts)
	require.NoError(t, err)
	require.NoError(t, res.Err())

	clock.mu.Lock()
	committed := clock.at
	clock.mu.Unlock()
	require.False(t, committed.IsZero(), "node 3 committed")
	assert.True(t, committed.Before(rec.last()), "the final ack must follow node 3's commit")
}

func TestStage_CRCMismatchBlamesReceiver(t *testing.T) {
	nodes := startChain(t, 2)
	data := payload(1000)
	stream := openRaw(t, dial(t, nodes[0].addr), rawHeader("chunk-crc", 1, data, nodes[1]))
	require.NoError(t, stream.Send(&pb.WritePacket{Packet: &pb.WritePacket_Data{Data: &pb.DataPacket{
		Seqno: 0, Offset: 0, Data: data, Crc32C: wire.CRC(data) + 1, Last: true,
	}}}))

	ack, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, []string{"n1=CHECKSUM_MISMATCH"}, ackCodes(ack))
	assert.Equal(t, int64(0), ack.GetSeqno())
	_, err = stream.Recv()
	assert.Error(t, err, "the stream ends after an error ack")

	requireCleanedUp(t, 2*time.Second, nodes...)
	for _, n := range nodes {
		assert.False(t, n.store.Exists("chunk-crc"), n.id)
	}
}

func TestStage_SHAMismatch(t *testing.T) {
	nodes := startChain(t, 3)
	data := payload(100 * 1024)
	h := header("chunk-sha", 1, data)
	h.SHA256 = bytes.Repeat([]byte{0xab}, 32)

	res, err := wire.Send(context.Background(), dial(t, nodes[0].addr), chainOf(nodes), h, wire.BytesSource(data), longOpts)
	require.NoError(t, err)
	assert.True(t, res.Final)
	assert.Equal(t, []string{"n1=CHECKSUM_MISMATCH", "n2=CHECKSUM_MISMATCH", "n3=CHECKSUM_MISMATCH"}, codesOf(res))

	requireCleanedUp(t, 2*time.Second, nodes...)
	for _, n := range nodes {
		assert.False(t, n.store.Exists("chunk-sha"), n.id)
	}
}

func TestStage_DownstreamDiesMidStream(t *testing.T) {
	nodes := startChain(t, 3)
	rec := newAckRecorder()
	client := dial(t, nodes[0].addr, rec.option())
	data := payload(150 * 1024)
	src := newGatedSource(t, data)

	done := sendAsync(context.Background(), client, chainOf(nodes), header("chunk-dies", 1, data), src, longOpts)
	first := rec.next(t)
	require.Equal(t, int64(0), first.GetSeqno())
	require.Equal(t, []string{"n1=OK", "n2=OK", "n3=OK"}, ackCodes(first))

	nodes[2].srv.Stop()
	// The failure travels up the chain while the client still holds the
	// rest of the chunk.
	errAck := rec.next(t)
	src.open()

	r := waitSend(t, done)
	require.NoError(t, r.err)
	assert.Equal(t, []string{"n1=ABORTED", "n2=ABORTED", "n3=UNREACHABLE"}, ackCodes(errAck))
	assert.Equal(t, []string{"n1=ABORTED", "n2=ABORTED", "n3=UNREACHABLE"}, codesOf(r.res))
	assert.False(t, r.res.Final)
	require.Len(t, r.res.Blamed(), 1)
	assert.Equal(t, "n3", r.res.Blamed()[0].ID)

	requireCleanedUp(t, 2*time.Second, nodes...)
}

// silentServer reads a WriteChunk stream but never acks.
type silentServer struct {
	pb.UnimplementedStorageServiceServer
	packets atomic.Int32
}

func (s *silentServer) WriteChunk(stream grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck]) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		if msg.GetData() != nil {
			s.packets.Add(1)
		}
	}
}

func TestStage_WindowBoundsAndAckTimeout(t *testing.T) {
	n1 := startNode(t, "n1", withWindow(4), withAckTimeout(500*time.Millisecond))
	fake := &silentServer{}
	lis := listen(t)
	srv := grpc.NewServer()
	pb.RegisterStorageServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	chain := []wire.Node{{ID: "n1", Addr: n1.addr}, {ID: "n2", Addr: lis.Addr().String()}}
	data := payload(10 * wire.PacketSize)
	start := time.Now()
	res, err := wire.Send(context.Background(), dial(t, n1.addr), chain, header("chunk-window", 1, data), wire.BytesSource(data), longOpts)
	elapsed := time.Since(start)
	require.NoError(t, err)

	assert.Equal(t, []string{"n1=ABORTED", "n2=UNREACHABLE"}, codesOf(res))
	assert.Less(t, elapsed, 2*time.Second)
	assert.Equal(t, int32(4), fake.packets.Load(), "the stage forwards at most Window unacked packets")
	requireCleanedUp(t, 2*time.Second, n1)
}

// TestStage_HungTailBlamedWithEqualTimeouts gives the sender and every stage
// the same base ack timeout. The waits grow up the chain (ChainAckTimeout),
// so the deepest waiter, n2, fires first and blames the hung tail; the
// healthy nodes above it report ABORTED and are not blamed.
func TestStage_HungTailBlamedWithEqualTimeouts(t *testing.T) {
	const base = 400 * time.Millisecond
	nodes := startChain(t, 2, withWindow(4), withAckTimeout(base))
	fake := &silentServer{}
	lis := listen(t)
	srv := grpc.NewServer()
	pb.RegisterStorageServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	chain := append(chainOf(nodes), wire.Node{ID: "n3", Addr: lis.Addr().String()})
	data := payload(40 * wire.PacketSize)
	res, err := wire.Send(context.Background(), dial(t, nodes[0].addr), chain, header("chunk-hung-tail", 1, data),
		wire.BytesSource(data), wire.Options{Window: 4, AckTimeout: base})
	require.NoError(t, err)

	assert.Equal(t, []string{"n1=ABORTED", "n2=ABORTED", "n3=UNREACHABLE"}, codesOf(res))
	require.Len(t, res.Blamed(), 1)
	assert.Equal(t, "n3", res.Blamed()[0].ID)
	assert.False(t, res.Final)
	requireCleanedUp(t, 2*time.Second, nodes...)
}

// TestStage_HungMiddleBlamedWithEqualTimeouts: with equal base timeouts and
// a hung middle node, the head (waiting on two nodes) fires before the
// sender (waiting on three) and blames the middle node, not itself.
func TestStage_HungMiddleBlamedWithEqualTimeouts(t *testing.T) {
	const base = 400 * time.Millisecond
	n1 := startNode(t, "n1", withWindow(4), withAckTimeout(base))
	n3 := startNode(t, "n3", withWindow(4), withAckTimeout(base))
	fake := &silentServer{}
	lis := listen(t)
	srv := grpc.NewServer()
	pb.RegisterStorageServiceServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	chain := []wire.Node{{ID: "n1", Addr: n1.addr}, {ID: "n2", Addr: lis.Addr().String()}, {ID: "n3", Addr: n3.addr}}
	data := payload(40 * wire.PacketSize)
	res, err := wire.Send(context.Background(), dial(t, n1.addr), chain, header("chunk-hung-middle", 1, data),
		wire.BytesSource(data), wire.Options{Window: 4, AckTimeout: base})
	require.NoError(t, err)

	assert.Equal(t, []string{"n1=ABORTED", "n2=UNREACHABLE"}, codesOf(res))
	require.Len(t, res.Blamed(), 1)
	assert.Equal(t, "n2", res.Blamed()[0].ID)
	requireCleanedUp(t, 2*time.Second, n1, n3)
}

func TestStage_UpstreamCancelCleansUp(t *testing.T) {
	nodes := startChain(t, 3)
	rec := newAckRecorder()
	client := dial(t, nodes[0].addr, rec.option())
	data := payload(150 * 1024)
	src := newGatedSource(t, data)

	ctx, cancel := context.WithCancel(context.Background())
	done := sendAsync(ctx, client, chainOf(nodes), header("chunk-cancel", 1, data), src, longOpts)
	rec.next(t) // mid-chunk: packet 0 is acked by every node
	for _, n := range nodes {
		require.Equal(t, 1, n.reg.Len(), n.id)
	}

	cancel()
	src.open()
	r := waitSend(t, done)
	require.ErrorIs(t, r.err, context.Canceled)

	requireCleanedUp(t, 2*time.Second, nodes...)
	for _, n := range nodes {
		assert.False(t, n.store.Exists("chunk-cancel"), n.id)
	}
}

func TestStage_RejectsSelfOrDuplicateInChain(t *testing.T) {
	nodes := startChain(t, 2)
	client := dial(t, nodes[0].addr)
	data := payload(10)
	many := make([]*testNode, wire.MaxChainLength)
	for i := range many {
		many[i] = &testNode{id: fmt.Sprintf("x%d", i), addr: "127.0.0.1:1"}
	}
	cases := map[string]*pb.WriteHeader{
		"self":      rawHeader("chunk-self", 1, data, nodes[1], nodes[0]),
		"duplicate": rawHeader("chunk-dup", 1, data, nodes[1], nodes[1]),
		"too long":  rawHeader("chunk-long", 1, data, many...),
	}
	for name, hdr := range cases {
		t.Run(name, func(t *testing.T) {
			stream := openRaw(t, client, hdr)
			_, err := stream.Recv()
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		})
	}
	assert.Equal(t, 0, nodes[0].reg.Len())
	assert.Equal(t, 0, nodes[1].reg.Len(), "node 2 was never contacted")
}

func TestStage_RejectsBadHeader(t *testing.T) {
	n1 := startNode(t, "n1")
	client := dial(t, n1.addr)
	data := payload(10)
	mutate := map[string]func(*pb.WriteHeader){
		"empty chunk id": func(h *pb.WriteHeader) { h.ChunkId = "" },
		"negative size":  func(h *pb.WriteHeader) { h.ExpectedSize = -1 },
		"oversized":      func(h *pb.WriteHeader) { h.ExpectedSize = chunk.MaxChunkBytes + 1 },
		"short sha":      func(h *pb.WriteHeader) { h.ExpectedSha256 = h.ExpectedSha256[:31] },
	}
	for name, m := range mutate {
		t.Run(name, func(t *testing.T) {
			hdr := rawHeader("chunk-bad", 1, data)
			m(hdr)
			stream := openRaw(t, client, hdr)
			_, err := stream.Recv()
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		})
	}
	t.Run("data first", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream, err := client.WriteChunk(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&pb.WritePacket{Packet: &pb.WritePacket_Data{Data: &pb.DataPacket{Data: data, Crc32C: wire.CRC(data), Last: true}}}))
		_, err = stream.Recv()
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
	})
}

func TestStage_StaleGenerationRejected(t *testing.T) {
	n1 := startNode(t, "n1")
	client := dial(t, n1.addr)
	data := payload(10)

	openRaw(t, client, rawHeader("chunk-stale", 5, data))
	require.Eventually(t, func() bool { return n1.reg.Len() == 1 }, 2*time.Second, 5*time.Millisecond)

	stream := openRaw(t, client, rawHeader("chunk-stale", 3, data))
	ack, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, int64(-1), ack.GetSeqno())
	assert.Equal(t, []string{"n1=STALE_GENERATION"}, ackCodes(ack))
	_, err = stream.Recv()
	assert.Error(t, err, "the stream ends after an error ack")
	assert.Equal(t, 1, n1.reg.Len(), "generation 5 still holds its claim")
}

func TestStage_NewerGenerationSupersedes(t *testing.T) {
	nodes := startChain(t, 2)
	rec := newAckRecorder()
	data := payload(150 * 1024)
	h1 := header("chunk-gen", 1, data)
	src1 := newGatedSource(t, data)
	gen1 := sendAsync(context.Background(), dial(t, nodes[0].addr, rec.option()), chainOf(nodes), h1, src1, longOpts)
	rec.next(t) // generation 1 is mid-chunk on both nodes

	h2 := header("chunk-gen", 2, data)
	res2, err := wire.Send(context.Background(), dial(t, nodes[0].addr), chainOf(nodes), h2, wire.BytesSource(data), longOpts)
	require.NoError(t, err)
	require.NoError(t, res2.Err())
	assert.Len(t, res2.Confirmed(h2.SHA256), 2)

	src1.open()
	r1 := waitSend(t, gen1)
	require.NoError(t, r1.err)
	assert.False(t, r1.res.Final)
	assert.Error(t, r1.res.Err(), "generation 1 ends with an error")

	requireCleanedUp(t, 2*time.Second, nodes...)
	for _, n := range nodes {
		ids, err := n.store.List()
		require.NoError(t, err)
		assert.Equal(t, []string{"chunk-gen"}, ids, n.id)
		sum, err := n.store.Verify("chunk-gen")
		require.NoError(t, err)
		assert.Equal(t, h2.SHA256, sum)
	}
}

func TestStage_ConflictDifferentContent(t *testing.T) {
	nodes := startChain(t, 2)
	storeChunk(t, nodes[1].store, "chunk-conflict", payload(5000)[1000:])

	data := payload(4000)
	h := header("chunk-conflict", 1, data)
	res, err := wire.Send(context.Background(), dial(t, nodes[0].addr), chainOf(nodes), h, wire.BytesSource(data), longOpts)
	require.NoError(t, err)
	assert.True(t, res.Final)
	assert.Equal(t, []string{"n1=OK", "n2=CONFLICT"}, codesOf(res))
	assert.Len(t, res.Confirmed(h.SHA256), 1, "node 1 keeps its commit")
	requireCleanedUp(t, 2*time.Second, nodes...)
}

func TestStage_NoSpace(t *testing.T) {
	n1 := startNode(t, "n1", withCapacity(1000))
	data := payload(4096)
	stream := openRaw(t, dial(t, n1.addr), rawHeader("chunk-full", 1, data))
	ack, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, int64(-1), ack.GetSeqno())
	assert.Equal(t, []string{"n1=NO_SPACE"}, ackCodes(ack))
	requireCleanedUp(t, 2*time.Second, n1)
}

func TestStage_UpstreamSilenceOrEarlyEOFAborts(t *testing.T) {
	data := payload(2 * wire.PacketSize)
	first := data[:wire.PacketSize]
	cases := map[string]struct {
		after func(grpc.BidiStreamingClient[pb.WritePacket, pb.WriteAck])
		want  []string
	}{
		"silence": {after: func(grpc.BidiStreamingClient[pb.WritePacket, pb.WriteAck]) {}, want: []string{"n1=ABORTED"}},
		"early EOF": {
			after: func(s grpc.BidiStreamingClient[pb.WritePacket, pb.WriteAck]) { _ = s.CloseSend() },
			want:  []string{"n1=ERROR"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			// Only node 1 times out: node 2 hears from node 1 within its own,
			// longer, timeout.
			nodes := []*testNode{startNode(t, "n1", withAckTimeout(300*time.Millisecond)), startNode(t, "n2")}
			stream := openRaw(t, dial(t, nodes[0].addr), rawHeader("chunk-quiet", 1, data, nodes[1]))
			require.NoError(t, stream.Send(&pb.WritePacket{Packet: &pb.WritePacket_Data{Data: &pb.DataPacket{
				Seqno: 0, Offset: 0, Data: first, Crc32C: wire.CRC(first),
			}}}))
			ack, err := stream.Recv()
			require.NoError(t, err)
			require.Equal(t, []string{"n1=OK", "n2=OK"}, ackCodes(ack))

			tc.after(stream)
			ack, err = stream.Recv()
			require.NoError(t, err)
			assert.Equal(t, tc.want, ackCodes(ack))
			assert.Equal(t, int64(1), ack.GetSeqno(), "packet 1 was in progress")
			requireCleanedUp(t, 2*time.Second, nodes...)
		})
	}
}

// A retried write of a chunk the node already stores must succeed even when
// the node has no room for another copy: Commit is idempotent.
func TestStage_StoredChunkSkipsSpaceCheck(t *testing.T) {
	n1 := startNode(t, "n1", withCapacity(5000))
	data := payload(4096)
	storeChunk(t, n1.store, "chunk-again", data)
	free, err := n1.store.FreeSpace()
	require.NoError(t, err)
	require.Less(t, free, uint64(len(data)), "no room for a second copy")

	h := header("chunk-again", 2, data)
	res, err := wire.Send(context.Background(), dial(t, n1.addr), chainOf([]*testNode{n1}), h, wire.BytesSource(data), longOpts)
	require.NoError(t, err)
	require.NoError(t, res.Err())
	assert.Equal(t, []string{"n1=OK"}, codesOf(res))
	assert.Len(t, res.Confirmed(h.SHA256), 1)
	requireCleanedUp(t, 2*time.Second, n1)
}
