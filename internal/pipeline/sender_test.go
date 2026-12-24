package pipeline

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// ---------------------------------------------------------------------------
// Fake storage node
// ---------------------------------------------------------------------------

type writeChunkStream = grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck]

// fakeNode is a StorageServiceServer whose WriteChunk behaviour each test
// scripts through handle.
type fakeNode struct {
	pb.UnimplementedStorageServiceServer
	handle func(writeChunkStream) error
	opened atomic.Int32
}

func (f *fakeNode) WriteChunk(s writeChunkStream) error {
	f.opened.Add(1)
	return f.handle(s)
}

// newFakeClient serves f over bufconn and returns a client connected to it.
func newFakeClient(t *testing.T, handle func(writeChunkStream) error, opts ...grpc.DialOption) (pb.StorageServiceClient, *fakeNode) {
	t.Helper()
	f := &fakeNode{handle: handle}

	lis := bufconn.Listen(4 << 20)
	srv := grpc.NewServer()
	pb.RegisterStorageServiceServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	opts = append([]grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, opts...)
	conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewStorageServiceClient(conn), f
}

// recorder collects what the fake received, safe for concurrent use.
type recorder struct {
	mu      sync.Mutex
	header  *pb.WriteHeader
	packets []*pb.DataPacket
}

func (r *recorder) setHeader(h *pb.WriteHeader) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.header = h
}

func (r *recorder) add(p *pb.DataPacket) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.packets = append(r.packets, p)
	return len(r.packets)
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.packets)
}

func (r *recorder) snapshot() (*pb.WriteHeader, []*pb.DataPacket) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.header, append([]*pb.DataPacket(nil), r.packets...)
}

func recvHeader(s writeChunkStream) (*pb.WriteHeader, error) {
	m, err := s.Recv()
	if err != nil {
		return nil, err
	}
	h := m.GetHeader()
	if h == nil {
		return nil, status.Error(codes.InvalidArgument, "first message is not a header")
	}
	return h, nil
}

func recvData(s writeChunkStream) (*pb.DataPacket, error) {
	m, err := s.Recv()
	if err != nil {
		return nil, err
	}
	d := m.GetData()
	if d == nil {
		return nil, status.Error(codes.InvalidArgument, "expected a data packet")
	}
	return d, nil
}

func st(id string, code pb.WriteStatus, sha []byte) *pb.NodeWriteStatus {
	return &pb.NodeWriteStatus{NodeId: id, Code: code, Sha256: sha}
}

func okAll(ids []string, sha []byte) []*pb.NodeWriteStatus {
	out := make([]*pb.NodeWriteStatus, len(ids))
	for i, id := range ids {
		out[i] = st(id, pb.WriteStatus_WRITE_STATUS_OK, sha)
	}
	return out
}

var (
	n1     = Node{ID: "n1", Addr: "a1:1"}
	n2     = Node{ID: "n2", Addr: "a2:1"}
	n3     = Node{ID: "n3", Addr: "a3:1"}
	chain3 = []Node{n1, n2, n3}
	ids3   = []string{"n1", "n2", "n3"}
)

func payload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + 3)
	}
	return b
}

func header(data []byte) Header {
	sum := sha256.Sum256(data)
	return Header{ChunkID: "c1", FileID: "f1", Generation: 7, Size: int64(len(data)), SHA256: sum[:]}
}

// ackingNode returns a handler that records everything and acks each packet
// OK for ids; the final ack carries sha256 of the received bytes.
func ackingNode(rec *recorder, ids []string) func(writeChunkStream) error {
	return func(s writeChunkStream) error {
		h, err := recvHeader(s)
		if err != nil {
			return err
		}
		rec.setHeader(h)
		sum := sha256.New()
		for {
			d, err := recvData(s)
			if err != nil {
				return err
			}
			rec.add(d)
			sum.Write(d.GetData())
			var sha []byte
			if d.GetLast() {
				sha = sum.Sum(nil)
			}
			if err := s.Send(&pb.WriteAck{Seqno: d.GetSeqno(), Statuses: okAll(ids, sha)}); err != nil {
				return err
			}
			if d.GetLast() {
				return nil
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestSend_HappyPath3Nodes(t *testing.T) {
	rec := &recorder{}
	c, _ := newFakeClient(t, ackingNode(rec, ids3))

	data := payload(150 * 1024)
	h := header(data)
	res, err := Send(context.Background(), c, chain3, h, BytesSource(data), Options{})
	require.NoError(t, err)

	gotH, packets := rec.snapshot()
	require.NotNil(t, gotH)
	assert.Equal(t, "c1", gotH.GetChunkId())
	assert.Equal(t, "f1", gotH.GetFileId())
	assert.Equal(t, uint64(7), gotH.GetGeneration())
	assert.Equal(t, int64(len(data)), gotH.GetExpectedSize())
	assert.Equal(t, h.SHA256, gotH.GetExpectedSha256())
	require.Len(t, gotH.GetDownstream(), 2)
	assert.Equal(t, "n2", gotH.GetDownstream()[0].GetNodeId())
	assert.Equal(t, "a2:1", gotH.GetDownstream()[0].GetAddress())
	assert.Equal(t, "n3", gotH.GetDownstream()[1].GetNodeId())
	assert.Equal(t, "a3:1", gotH.GetDownstream()[1].GetAddress())

	require.Len(t, packets, 3)
	var off int64
	for i, p := range packets {
		assert.Equal(t, int64(i), p.GetSeqno())
		assert.Equal(t, off, p.GetOffset())
		assert.Equal(t, CRC(p.GetData()), p.GetCrc32C())
		assert.Equal(t, i == len(packets)-1, p.GetLast())
		off += int64(len(p.GetData()))
	}
	assert.Equal(t, int64(len(data)), off)

	assert.True(t, res.Final)
	assert.Equal(t, chain3, res.Confirmed(h.SHA256))
	assert.Empty(t, res.Blamed())
	assert.NoError(t, res.Err())
}

func TestSend_EmptyChunk(t *testing.T) {
	rec := &recorder{}
	c, _ := newFakeClient(t, ackingNode(rec, ids3))

	h := header(nil)
	res, err := Send(context.Background(), c, chain3, h, BytesSource(nil), Options{})
	require.NoError(t, err)

	_, packets := rec.snapshot()
	require.Len(t, packets, 1)
	assert.Equal(t, int64(0), packets[0].GetSeqno())
	assert.Equal(t, int64(0), packets[0].GetOffset())
	assert.Empty(t, packets[0].GetData())
	assert.True(t, packets[0].GetLast())
	assert.Equal(t, chain3, res.Confirmed(h.SHA256))
}

func TestSend_WindowBound(t *testing.T) {
	rec := &recorder{}
	c, _ := newFakeClient(t, func(s writeChunkStream) error {
		if _, err := recvHeader(s); err != nil {
			return err
		}
		for {
			d, err := recvData(s)
			if err != nil {
				return err
			}
			rec.add(d)
		}
	})

	data := payload(10 * PacketSize)
	type out struct {
		res Result
		err error
	}
	done := make(chan out, 1)
	go func() {
		res, err := Send(context.Background(), c, chain3, header(data), BytesSource(data),
			Options{Window: 4, AckTimeout: 500 * time.Millisecond})
		done <- out{res, err}
	}()

	require.Eventually(t, func() bool { return rec.count() >= 4 }, time.Second, 5*time.Millisecond)
	assert.Equal(t, 4, rec.count())
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, 4, rec.count(), "sender exceeded the window")

	select {
	case o := <-done:
		require.NoError(t, o.err)
		assert.False(t, o.res.Final)
		assert.Equal(t, []Node{n1}, o.res.Blamed())
		require.Len(t, o.res.Statuses, 1)
		assert.Equal(t, pb.WriteStatus_WRITE_STATUS_UNREACHABLE, o.res.Statuses[0].Code)
		assert.Error(t, o.res.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not time out")
	}
}

func TestSend_ErrorAckBlamesNamedNode(t *testing.T) {
	c, _ := newFakeClient(t, func(s writeChunkStream) error {
		if _, err := recvHeader(s); err != nil {
			return err
		}
		for {
			d, err := recvData(s)
			if err != nil {
				return err
			}
			if d.GetSeqno() == 2 {
				return s.Send(&pb.WriteAck{Seqno: 2, Statuses: []*pb.NodeWriteStatus{
					st("n1", pb.WriteStatus_WRITE_STATUS_ABORTED, nil),
					st("n2", pb.WriteStatus_WRITE_STATUS_UNREACHABLE, nil),
				}})
			}
			if err := s.Send(&pb.WriteAck{Seqno: d.GetSeqno(), Statuses: okAll(ids3, nil)}); err != nil {
				return err
			}
		}
	})

	data := payload(5 * PacketSize)
	res, err := Send(context.Background(), c, chain3, header(data), BytesSource(data), Options{})
	require.NoError(t, err)
	assert.False(t, res.Final)
	assert.Equal(t, []Node{n2}, res.Blamed())
	assert.Empty(t, res.Confirmed(header(data).SHA256))
	require.Len(t, res.Statuses, 2)
	assert.Equal(t, n1, res.Statuses[0].Node)
	assert.Equal(t, pb.WriteStatus_WRITE_STATUS_ABORTED, res.Statuses[0].Code)
	assert.Error(t, res.Err())
}

func TestSend_PartialFinal(t *testing.T) {
	data := payload(PacketSize + 10)
	sha := header(data).SHA256
	c, _ := newFakeClient(t, func(s writeChunkStream) error {
		if _, err := recvHeader(s); err != nil {
			return err
		}
		for {
			d, err := recvData(s)
			if err != nil {
				return err
			}
			if d.GetLast() {
				return s.Send(&pb.WriteAck{Seqno: d.GetSeqno(), Statuses: []*pb.NodeWriteStatus{
					st("n1", pb.WriteStatus_WRITE_STATUS_OK, sha),
					st("n2", pb.WriteStatus_WRITE_STATUS_OK, sha),
					st("n3", pb.WriteStatus_WRITE_STATUS_CHECKSUM_MISMATCH, nil),
				}})
			}
			if err := s.Send(&pb.WriteAck{Seqno: d.GetSeqno(), Statuses: okAll(ids3, nil)}); err != nil {
				return err
			}
		}
	})

	res, err := Send(context.Background(), c, chain3, header(data), BytesSource(data), Options{})
	require.NoError(t, err)
	assert.True(t, res.Final)
	assert.Equal(t, []Node{n1, n2}, res.Confirmed(sha))
	assert.Equal(t, []Node{n3}, res.Blamed())
	assert.Error(t, res.Err())
}

func TestSend_BrokenStreamBlamesFirst(t *testing.T) {
	rec := &recorder{}
	c, _ := newFakeClient(t, func(s writeChunkStream) error {
		if _, err := recvHeader(s); err != nil {
			return err
		}
		for {
			d, err := recvData(s)
			if err != nil {
				return err
			}
			if err := s.Send(&pb.WriteAck{Seqno: d.GetSeqno(), Statuses: okAll(ids3, nil)}); err != nil {
				return err
			}
			if rec.add(d) == 3 {
				return status.Error(codes.Unavailable, "node going away")
			}
		}
	})

	data := payload(10 * PacketSize)
	res, err := Send(context.Background(), c, chain3, header(data), BytesSource(data), Options{})
	require.NoError(t, err)
	assert.False(t, res.Final)
	assert.Equal(t, []Node{n1}, res.Blamed())
	require.Len(t, res.Statuses, 1)
	assert.Equal(t, pb.WriteStatus_WRITE_STATUS_UNREACHABLE, res.Statuses[0].Code)
	assert.Contains(t, res.Statuses[0].Message, "node going away")
}

func TestSend_OutOfOrderAckBlamesFirst(t *testing.T) {
	c, _ := newFakeClient(t, func(s writeChunkStream) error {
		if _, err := recvHeader(s); err != nil {
			return err
		}
		if _, err := recvData(s); err != nil {
			return err
		}
		if err := s.Send(&pb.WriteAck{Seqno: 1, Statuses: okAll(ids3, nil)}); err != nil {
			return err
		}
		<-s.Context().Done()
		return nil
	})

	data := payload(3 * PacketSize)
	res, err := Send(context.Background(), c, chain3, header(data), BytesSource(data), Options{})
	require.NoError(t, err)
	assert.Equal(t, []Node{n1}, res.Blamed())
	assert.False(t, res.Final)
}

func TestSend_RejectsDuplicateChain(t *testing.T) {
	c, f := newFakeClient(t, ackingNode(&recorder{}, ids3))
	long := make([]Node, MaxChainLength+1)
	for i := range long {
		long[i] = Node{ID: string(rune('a' + i)), Addr: "x"}
	}
	for name, chain := range map[string][]Node{
		"duplicate": {n1, n2, n1},
		"empty":     nil,
		"too long":  long,
	} {
		_, err := Send(context.Background(), c, chain, header(nil), BytesSource(nil), Options{})
		assert.Error(t, err, name)
	}
	assert.Equal(t, int32(0), f.opened.Load(), "no stream may be opened for an invalid chain")
}

func TestSend_CtxCancelReturnsError(t *testing.T) {
	gotHeader := make(chan struct{})
	c, _ := newFakeClient(t, func(s writeChunkStream) error {
		if _, err := recvHeader(s); err != nil {
			return err
		}
		close(gotHeader)
		<-s.Context().Done()
		return s.Context().Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	data := payload(3 * PacketSize)
	errc := make(chan error, 1)
	go func() {
		_, err := Send(ctx, c, chain3, header(data), BytesSource(data), Options{})
		errc <- err
	}()

	select {
	case <-gotHeader:
	case err := <-errc:
		t.Fatalf("Send returned before the header arrived: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the fake never received the header")
	}
	cancel()
	select {
	case err := <-errc:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return after cancel")
	}
}

// failingSource yields one good packet, then an error.
type failingSource struct{ calls int }

var errSource = errors.New("disk read failed")

func (s *failingSource) Next() ([]byte, bool, error) {
	s.calls++
	if s.calls == 1 {
		return payload(PacketSize), false, nil
	}
	return nil, false, errSource
}

func TestSend_SourceErrorReturned(t *testing.T) {
	c, _ := newFakeClient(t, ackingNode(&recorder{}, ids3))
	_, err := Send(context.Background(), c, chain3, header(nil), &failingSource{}, Options{})
	assert.ErrorIs(t, err, errSource)
}

// drainNode reads until the stream ends and never acks.
func drainNode(s writeChunkStream) error {
	for {
		if _, err := s.Recv(); err != nil {
			return err
		}
	}
}

// TestSend_StreamSendFailureBlamesFirst covers a non-EOF stream Send error,
// which must end Send promptly (well before AckTimeout) blaming chain[0].
func TestSend_StreamSendFailureBlamesFirst(t *testing.T) {
	cases := map[string]struct {
		h    Header
		data []byte
		opts []grpc.DialOption
	}{
		// Invalid UTF-8 in a proto3 string fails to marshal.
		"header": {h: Header{ChunkID: "\xff\xfe", Generation: 1}},
		// The header fits; a full data packet exceeds the send limit.
		"data packet": {
			h:    header(payload(PacketSize)),
			data: payload(PacketSize),
			opts: []grpc.DialOption{grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(1024))},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c, _ := newFakeClient(t, drainNode, tc.opts...)
			type out struct {
				res Result
				err error
			}
			done := make(chan out, 1)
			go func() {
				res, err := Send(context.Background(), c, chain3, tc.h, BytesSource(tc.data),
					Options{AckTimeout: 30 * time.Second})
				done <- out{res, err}
			}()
			select {
			case o := <-done:
				require.NoError(t, o.err)
				assert.False(t, o.res.Final)
				assert.Equal(t, []Node{n1}, o.res.Blamed())
			case <-time.After(5 * time.Second):
				t.Fatal("Send hung after a stream Send failure")
			}
		})
	}
}
