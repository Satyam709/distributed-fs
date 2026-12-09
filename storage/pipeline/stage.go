package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	dfserrors "github.com/satyam709/distributed-fs/internal/errors"
	"github.com/satyam709/distributed-fs/internal/logging"
	wire "github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/storage/chunk"
	"github.com/satyam709/distributed-fs/storage/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// StageConfig configures a Stage. Zero Window and AckTimeout mean
// wire.DefaultWindow and wire.DefaultAckTimeout.
type StageConfig struct {
	// NodeID is this node's ID as it appears in chains and acks.
	NodeID string
	// Window is the most packets received but not yet acked upstream.
	Window int
	// AckTimeout is the base ack timeout. The wait for each downstream ack
	// is wire.ChainAckTimeout(AckTimeout, len(downstream)); mid-chunk, the
	// wait for the next packet from upstream while nothing is owed upstream
	// is AckTimeout.
	AckTimeout time.Duration
}

// Dialer yields connections to downstream nodes. replication.PeerDialer
// satisfies it.
type Dialer interface {
	Get(addr string) (*grpc.ClientConn, error)
}

// Stage serves WriteChunk streams: it writes each chunk locally, forwards it
// to the next node of the chain and acks upstream in seqno order, merging
// its own status with the downstream ones.
type Stage struct {
	cfg    StageConfig
	store  store.Store
	dialer Dialer
	reg    *Registry
	logger *logging.CLogger
}

// NewStage returns a Stage that writes to s, reaches downstream nodes
// through d and claims chunks in reg.
func NewStage(cfg StageConfig, s store.Store, d Dialer, reg *Registry, logger *logging.CLogger) *Stage {
	if cfg.Window <= 0 {
		cfg.Window = wire.DefaultWindow
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = wire.DefaultAckTimeout
	}
	if logger == nil {
		logger = logging.NewCLogger()
	}
	return &Stage{
		cfg:    cfg,
		store:  s,
		dialer: d,
		reg:    reg,
		logger: logger.With(slog.String("component", "PipelineStage")),
	}
}

// Serve runs one WriteChunk stream. A malformed header fails the stream
// with InvalidArgument and no ack; every other outcome ends with a final
// or error ack, unless the upstream stream itself is gone.
//
// Every exit aborts the chunk writer unless the chunk was committed, closes
// the downstream stream, stops the stream's goroutines and releases the
// generation claim before the last ack is sent. The upstream receive loop
// is the one exception: it may be blocked in Recv, which only returns once
// Serve has returned and gRPC has ended the stream.
func (st *Stage) Serve(stream grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck]) error {
	hdr, err := recvHeader(stream)
	if err != nil {
		return err
	}
	if err := st.checkHeader(hdr); err != nil {
		return status.Errorf(codes.InvalidArgument, "WriteChunk: %v", err)
	}
	logger := st.logger.With(
		slog.String("chunkId", hdr.GetChunkId()),
		slog.Uint64("generation", hdr.GetGeneration()),
	)

	ctx, release, err := st.reg.Acquire(stream.Context(), hdr.GetChunkId(), hdr.GetGeneration())
	if errors.Is(err, ErrStaleGeneration) {
		logger.Warn("WriteChunk: stale generation rejected")
		return stream.Send(newAck(-1, st.own(pb.WriteStatus_WRITE_STATUS_STALE_GENERATION, err.Error())))
	}
	if err != nil {
		return status.FromContextError(err).Err()
	}
	defer release()

	ack, err := st.write(ctx, stream, hdr)
	release()
	if ack != nil {
		logOutcome(logger, ack)
		if sendErr := stream.Send(ack); sendErr != nil {
			return sendErr
		}
	}
	if err != nil {
		logger.Warn("WriteChunk: stream failed", slog.String("err", err.Error()))
	}
	return err
}

func recvHeader(stream grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck]) (*pb.WriteHeader, error) {
	msg, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return nil, status.Error(codes.InvalidArgument, "WriteChunk: stream ended before the header")
	}
	if err != nil {
		return nil, err
	}
	hdr := msg.GetHeader()
	if hdr == nil {
		return nil, status.Error(codes.InvalidArgument, "WriteChunk: the first packet must be a header")
	}
	return hdr, nil
}

// checkHeader validates hdr. The chain checks keep a stage from ever
// dialing itself, which would deadlock on its own generation claim.
func (st *Stage) checkHeader(hdr *pb.WriteHeader) error {
	switch size := hdr.GetExpectedSize(); {
	case hdr.GetChunkId() == "":
		return errors.New("empty chunk_id")
	case size < 0 || size > chunk.MaxChunkBytes:
		return fmt.Errorf("expected_size %d is outside [0, %d]", size, chunk.MaxChunkBytes)
	case len(hdr.GetExpectedSha256()) != 32:
		return fmt.Errorf("expected_sha256 has %d bytes, want 32", len(hdr.GetExpectedSha256()))
	case len(hdr.GetDownstream())+1 > wire.MaxChainLength:
		return fmt.Errorf("chain of %d nodes exceeds %d", len(hdr.GetDownstream())+1, wire.MaxChainLength)
	}
	seen := map[string]bool{st.cfg.NodeID: true}
	for _, n := range hdr.GetDownstream() {
		if n.GetNodeId() == "" || n.GetAddress() == "" {
			return errors.New("downstream node without node_id or address")
		}
		if seen[n.GetNodeId()] {
			return fmt.Errorf("node %q appears twice in the chain, counting this node", n.GetNodeId())
		}
		seen[n.GetNodeId()] = true
	}
	return nil
}

// write runs the write of one chunk under its claim, whose context is ctx.
// It returns the ack that ends the stream, if one is due, once everything
// but the claim is cleaned up.
func (st *Stage) write(ctx context.Context, up grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck], hdr *pb.WriteHeader) (*pb.WriteAck, error) {
	if ack := st.checkSpace(hdr); ack != nil {
		return ack, nil
	}
	w, err := chunk.NewChunkWriter(hdr.GetChunkId(), st.store)
	if err != nil {
		return newAck(-1, st.own(pb.WriteStatus_WRITE_STATUS_ERROR, "open writer: "+err.Error())), nil
	}

	window := st.cfg.Window
	r := &run{
		st:        st,
		hdr:       hdr,
		up:        up,
		ctx:       ctx,
		writer:    w,
		done:      make(chan struct{}),
		slots:     make(chan struct{}, window),
		received:  make(chan received),
		toWrite:   make(chan *pb.DataPacket, window),
		written:   make(chan written),
		toForward: make(chan *pb.DataPacket, window),
		dsEvents:  make(chan dsEvent),
	}
	return r.run()
}

// checkSpace returns the error ack that rejects hdr's chunk for lack of
// space, or nil. A chunk the store already holds skips the check, so that
// a retried write of a committed chunk succeeds on a full node: Commit then
// decides (identical content is an idempotent success, different content
// a conflict).
func (st *Stage) checkSpace(hdr *pb.WriteHeader) *pb.WriteAck {
	if st.store.Exists(hdr.GetChunkId()) {
		return nil
	}
	free, err := st.store.FreeSpace()
	if err != nil {
		return newAck(-1, st.own(pb.WriteStatus_WRITE_STATUS_ERROR, "free space: "+err.Error()))
	}
	if free < uint64(hdr.GetExpectedSize()) {
		return newAck(-1, st.own(pb.WriteStatus_WRITE_STATUS_NO_SPACE,
			fmt.Sprintf("%d bytes free, chunk needs %d", free, hdr.GetExpectedSize())))
	}
	return nil
}

// run is the state of one chunk write. Four roles share it:
//   - receive reads upstream packets, verifies them and hands them to
//     coordinate; it holds a window slot per packet not yet acked upstream.
//   - writeLocal writes packets to the chunk writer and finalizes it.
//   - forward sends packets downstream; readAcks reads downstream acks.
//   - coordinate dispatches packets to writeLocal and forward, enforces the
//     timeouts and sends acks upstream in seqno order.
type run struct {
	st     *Stage
	hdr    *pb.WriteHeader
	up     grpc.BidiStreamingServer[pb.WritePacket, pb.WriteAck]
	ctx    context.Context // the claim's context
	writer *chunk.ChunkWriter

	done      chan struct{}       // closed at teardown
	slots     chan struct{}       // one token per packet not yet acked upstream
	received  chan received       // receive → coordinate
	toWrite   chan *pb.DataPacket // coordinate → writeLocal; never full (see coordinate)
	written   chan written        // writeLocal → coordinate
	toForward chan *pb.DataPacket // coordinate → forward; never full
	dsEvents  chan dsEvent        // forward, readAcks → coordinate
	wg        sync.WaitGroup      // writeLocal, forward, readAcks
	committed bool                // set by writeLocal; read after wg.Wait
}

type received struct {
	pkt *pb.DataPacket
	bad *pb.NodeWriteStatus // the packet failed verification
	err error               // upstream Recv failed
}

type written struct {
	failed *pb.NodeWriteStatus // a non-last packet failed to write
	final  *pb.NodeWriteStatus // own outcome, for the last packet
}

type dsEvent struct {
	ack *pb.WriteAck
	err error
}

// run starts the roles, waits for coordinate's outcome and tears down:
// it stops the roles, closes the downstream stream, waits for every role
// but receive, and aborts the writer unless the chunk was committed.
func (r *run) run() (*pb.WriteAck, error) {
	dsCtx, dsCancel := context.WithCancel(r.ctx)
	go r.receive()
	r.wg.Go(r.writeLocal)
	if len(r.hdr.GetDownstream()) > 0 {
		r.wg.Go(func() { r.forward(dsCtx) })
	}

	ack, err := r.coordinate()

	close(r.done)
	dsCancel()
	r.wg.Wait()
	if !r.committed {
		r.writer.Abort()
	}
	return ack, err
}

// receive reads and verifies upstream packets until the last one, a bad
// one, or a Recv error.
func (r *run) receive() {
	var seqno, offset int64
	for {
		select {
		case r.slots <- struct{}{}:
		case <-r.done:
			return
		}
		msg, err := r.up.Recv()
		ev := received{err: err}
		if err == nil {
			ev.pkt, ev.bad = r.verify(msg.GetData(), seqno, offset)
		}
		select {
		case r.received <- ev:
		case <-r.done:
			return
		}
		if ev.err != nil || ev.bad != nil || ev.pkt.GetLast() {
			return
		}
		seqno++
		offset += int64(len(ev.pkt.GetData()))
	}
}

// verify checks that p is the packet expected at seqno and offset.
func (r *run) verify(p *pb.DataPacket, seqno, offset int64) (*pb.DataPacket, *pb.NodeWriteStatus) {
	bad := func(format string, args ...any) (*pb.DataPacket, *pb.NodeWriteStatus) {
		return nil, r.st.own(pb.WriteStatus_WRITE_STATUS_ERROR, fmt.Sprintf(format, args...))
	}
	if p == nil {
		return bad("packet %d: expected a data packet", seqno)
	}
	n := int64(len(p.GetData()))
	end := offset + n
	switch want := r.hdr.GetExpectedSize(); {
	case p.GetSeqno() != seqno:
		return bad("packet seqno %d, want %d", p.GetSeqno(), seqno)
	case p.GetOffset() != offset:
		return bad("packet %d: offset %d, want %d", seqno, p.GetOffset(), offset)
	case n > wire.PacketSize || (n == 0 && !p.GetLast()):
		return bad("packet %d: %d bytes", seqno, n)
	case wire.CRC(p.GetData()) != p.GetCrc32C():
		return nil, r.st.own(pb.WriteStatus_WRITE_STATUS_CHECKSUM_MISMATCH, fmt.Sprintf("packet %d fails its CRC32C", seqno))
	case end > want:
		return bad("packet %d overruns the expected size %d", seqno, want)
	case p.GetLast() && end != want:
		return bad("chunk ends at %d bytes, want %d", end, want)
	}
	return p, nil
}

// writeLocal writes packets in order and, after the last one, finalizes the
// chunk once its size is confirmed (receive checked it).
func (r *run) writeLocal() {
	for {
		var pkt *pb.DataPacket
		select {
		case pkt = <-r.toWrite:
		case <-r.done:
			return
		}
		var res written
		err := r.writer.Write(pkt.GetData())
		switch {
		case pkt.GetLast():
			res.final = r.finalize(err)
		case err != nil:
			res.failed = r.st.own(pb.WriteStatus_WRITE_STATUS_ERROR, fmt.Sprintf("write packet %d: %v", pkt.GetSeqno(), err))
		}
		select {
		case r.written <- res:
		case <-r.done:
			return
		}
		if pkt.GetLast() || res.failed != nil {
			return
		}
	}
}

// finalize commits the chunk and returns this node's final status.
func (r *run) finalize(writeErr error) *pb.NodeWriteStatus {
	err := writeErr
	if err == nil {
		err = r.writer.Finalize(r.hdr.GetExpectedSha256())
	}
	if err != nil {
		return r.st.own(finalizeCode(err), err.Error())
	}
	r.committed = true
	s := r.st.own(pb.WriteStatus_WRITE_STATUS_OK, "")
	s.Sha256 = r.writer.ComputedChecksum()
	return s
}

func finalizeCode(err error) pb.WriteStatus {
	switch {
	case errors.Is(err, dfserrors.ErrChecksumMismatch):
		return pb.WriteStatus_WRITE_STATUS_CHECKSUM_MISMATCH
	case errors.Is(err, dfserrors.ErrChunkExists):
		return pb.WriteStatus_WRITE_STATUS_CONFLICT
	case errors.Is(err, dfserrors.ErrInsufficientSpace):
		return pb.WriteStatus_WRITE_STATUS_NO_SPACE
	default:
		return pb.WriteStatus_WRITE_STATUS_ERROR
	}
}

// forward opens the downstream stream, starts readAcks and sends packets
// until the last one. A failed Send other than io.EOF is reported; on
// io.EOF the stream ended and readAcks reports why.
func (r *run) forward(ctx context.Context) {
	next := r.hdr.GetDownstream()[0]
	conn, err := r.st.dialer.Get(next.GetAddress())
	if err != nil {
		r.downstreamFailed(fmt.Errorf("dial: %w", err))
		return
	}
	stream, err := pb.NewStorageServiceClient(conn).WriteChunk(ctx)
	if err != nil {
		r.downstreamFailed(fmt.Errorf("open stream: %w", err))
		return
	}
	r.wg.Go(func() { r.readAcks(stream) })

	hdr := &pb.WriteHeader{
		ChunkId:        r.hdr.GetChunkId(),
		FileId:         r.hdr.GetFileId(),
		Generation:     r.hdr.GetGeneration(),
		Downstream:     r.hdr.GetDownstream()[1:],
		ExpectedSize:   r.hdr.GetExpectedSize(),
		ExpectedSha256: r.hdr.GetExpectedSha256(),
	}
	if err := stream.Send(&pb.WritePacket{Packet: &pb.WritePacket_Header{Header: hdr}}); err != nil {
		r.forwardFailed(err)
		return
	}
	for {
		var pkt *pb.DataPacket
		select {
		case pkt = <-r.toForward:
		case <-r.done:
			return
		}
		if err := stream.Send(&pb.WritePacket{Packet: &pb.WritePacket_Data{Data: pkt}}); err != nil {
			r.forwardFailed(err)
			return
		}
		if pkt.GetLast() {
			_ = stream.CloseSend()
			return
		}
	}
}

func (r *run) forwardFailed(err error) {
	if !errors.Is(err, io.EOF) {
		r.downstreamFailed(fmt.Errorf("send: %w", err))
	}
}

func (r *run) downstreamFailed(err error) {
	select {
	case r.dsEvents <- dsEvent{err: err}:
	case <-r.done:
	}
}

// readAcks hands every downstream ack, and finally the stream's error, to
// coordinate.
func (r *run) readAcks(stream grpc.BidiStreamingClient[pb.WritePacket, pb.WriteAck]) {
	for {
		ack, err := stream.Recv()
		select {
		case r.dsEvents <- dsEvent{ack: ack, err: err}:
		case <-r.done:
			return
		}
		if err != nil {
			return
		}
	}
}

// own returns this node's status.
func (st *Stage) own(code pb.WriteStatus, msg string) *pb.NodeWriteStatus {
	return &pb.NodeWriteStatus{NodeId: st.cfg.NodeID, Code: code, Message: msg}
}

func newAck(seqno int64, statuses ...*pb.NodeWriteStatus) *pb.WriteAck {
	return &pb.WriteAck{Seqno: seqno, Statuses: statuses}
}

func logOutcome(logger *logging.CLogger, ack *pb.WriteAck) {
	for _, s := range ack.GetStatuses() {
		if s.GetCode() != pb.WriteStatus_WRITE_STATUS_OK {
			logger.Warn("WriteChunk: write failed",
				slog.Int64("seqno", ack.GetSeqno()),
				slog.String("node", s.GetNodeId()),
				slog.String("code", s.GetCode().String()),
				slog.String("message", s.GetMessage()),
			)
			return
		}
	}
	logger.Info("WriteChunk: chunk written", slog.Int("nodes", len(ack.GetStatuses())))
}
