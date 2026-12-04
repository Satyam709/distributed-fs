package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"google.golang.org/grpc"
)

// Header describes the chunk being written.
type Header struct {
	ChunkID, FileID string
	Generation      uint64
	Size            int64
	SHA256          []byte
}

// Options tunes Send. Zero values mean DefaultWindow and DefaultAckTimeout.
type Options struct {
	// Window is the most packets sent but not yet acked.
	Window int
	// AckTimeout is the base ack timeout. Send waits
	// ChainAckTimeout(AckTimeout, len(chain)) for the ack of the oldest
	// unacked packet, so that a stage further down the chain times out
	// first and blames the node that is actually silent.
	AckTimeout time.Duration
}

// Send writes one chunk through chain over a WriteChunk stream. c reaches
// chain[0]; the header passes chain[1:] as the downstream list.
//
// The returned error is non-nil only when ctx is done, src fails, or the
// chain is invalid (empty, longer than MaxChainLength, or with duplicate
// IDs). Every remote failure is reported in the Result instead: an error
// ack as-is, and a broken stream, an ack timeout or an out-of-order or
// malformed ack as UNREACHABLE for chain[0].
func Send(ctx context.Context, c pb.StorageServiceClient, chain []Node, h Header, src Source, o Options) (Result, error) {
	if err := validateChain(chain); err != nil {
		return Result{}, err
	}
	if o.Window <= 0 {
		o.Window = DefaultWindow
	}
	if o.AckTimeout <= 0 {
		o.AckTimeout = DefaultAckTimeout
	}

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := c.WriteChunk(sctx)
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		return unreachable(chain, "open stream: "+err.Error()), nil
	}

	s := &sender{
		ctx:     sctx,
		stream:  stream,
		chain:   chain,
		slots:   make(chan struct{}, o.Window),
		sent:    make(chan sentPacket),
		srcErr:  make(chan error, 1),
		sendErr: make(chan error, 1),
		acks:    make(chan recvResult),
		timeout: ChainAckTimeout(o.AckTimeout, len(chain)),
	}
	var wg sync.WaitGroup
	wg.Go(func() { s.sendLoop(h, src) })
	wg.Go(s.recvLoop)
	// Cancel before waiting: both loops exit once the stream context is done.
	defer wg.Wait()
	defer cancel()

	res, err := s.coordinate(ctx)
	res.chain = chain
	return res, err
}

func validateChain(chain []Node) error {
	if len(chain) == 0 {
		return errors.New("pipeline: empty chain")
	}
	if len(chain) > MaxChainLength {
		return fmt.Errorf("pipeline: chain of %d nodes exceeds %d", len(chain), MaxChainLength)
	}
	seen := make(map[string]bool, len(chain))
	for _, n := range chain {
		if seen[n.ID] {
			return fmt.Errorf("pipeline: node %q appears twice in the chain", n.ID)
		}
		seen[n.ID] = true
	}
	return nil
}

// sender is the state of one Send call.
type sender struct {
	ctx     context.Context // the stream's context
	stream  grpc.BidiStreamingClient[pb.WritePacket, pb.WriteAck]
	chain   []Node
	slots   chan struct{}   // one token per unacked packet; capacity Window
	sent    chan sentPacket // packets about to be sent, in seqno order
	srcErr  chan error
	sendErr chan error // a non-EOF stream Send error
	acks    chan recvResult
	timeout time.Duration // the ack wait: ChainAckTimeout of the base
}

type sentPacket struct {
	seqno int64
	last  bool
}

type recvResult struct {
	ack *pb.WriteAck
	err error
}

// sendLoop sends the header, then the packets of src while fewer than
// Window are unacked. A failed stream Send goes to sendFailed.
func (s *sender) sendLoop(h Header, src Source) {
	downstream := make([]*pb.NodeInfo, 0, len(s.chain)-1)
	for _, n := range s.chain[1:] {
		downstream = append(downstream, &pb.NodeInfo{Address: n.Addr, NodeId: n.ID})
	}
	hdr := &pb.WritePacket{Packet: &pb.WritePacket_Header{Header: &pb.WriteHeader{
		ChunkId:        h.ChunkID,
		FileId:         h.FileID,
		Generation:     h.Generation,
		Downstream:     downstream,
		ExpectedSize:   h.Size,
		ExpectedSha256: h.SHA256,
	}}}
	if err := s.stream.Send(hdr); err != nil {
		s.sendFailed(err)
		return
	}

	var seqno, offset int64
	for {
		select {
		case s.slots <- struct{}{}:
		case <-s.ctx.Done():
			return
		}
		data, last, err := src.Next()
		if err == nil && (len(data) > PacketSize || (len(data) == 0 && !last)) {
			err = fmt.Errorf("packet %d has %d bytes", seqno, len(data))
		}
		if err != nil {
			s.srcErr <- fmt.Errorf("pipeline: source: %w", err)
			return
		}
		select {
		case s.sent <- sentPacket{seqno: seqno, last: last}:
		case <-s.ctx.Done():
			return
		}
		pkt := &pb.WritePacket{Packet: &pb.WritePacket_Data{Data: &pb.DataPacket{
			Seqno:  seqno,
			Offset: offset,
			Data:   data,
			Crc32C: CRC(data),
			Last:   last,
		}}}
		if err := s.stream.Send(pkt); err != nil {
			s.sendFailed(err)
			return
		}
		if last {
			_ = s.stream.CloseSend()
			return
		}
		seqno++
		offset += int64(len(data))
	}
}

// sendFailed handles a failed stream Send. io.EOF means the stream ended and
// Recv returns why. Any other error (such as a marshal failure) is reported
// to coordinate directly, since no ack or timer may be pending to end it.
func (s *sender) sendFailed(err error) {
	if !errors.Is(err, io.EOF) {
		s.sendErr <- err
	}
}

// recvLoop hands every ack, and finally the stream's error, to coordinate.
func (s *sender) recvLoop() {
	for {
		ack, err := s.stream.Recv()
		select {
		case s.acks <- recvResult{ack: ack, err: err}:
		case <-s.ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

// coordinate tracks unacked packets, matches acks to them in order, frees
// window slots and enforces the ack timeout. ctx is the caller's context.
func (s *sender) coordinate(ctx context.Context) (Result, error) {
	var (
		unacked []sentPacket
		lastSeq int64 = -1 // seqno of the last packet, once it is sent
		res     Result
	)
	timer := time.NewTimer(s.timeout)
	timer.Stop()
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return res, ctx.Err()

		case err := <-s.srcErr:
			return res, err

		case err := <-s.sendErr:
			if ctx.Err() != nil {
				return res, ctx.Err()
			}
			return unreachable(s.chain, "send: "+err.Error()), nil

		case <-s.ctx.Done():
			// Only the caller's ctx cancels the stream while coordinate
			// runs, so this is ctx's cancellation seen first through the
			// stream context; it keeps coordinate from outliving the stream.
			return res, ctx.Err()

		case p := <-s.sent:
			unacked = append(unacked, p)
			if len(unacked) == 1 {
				timer.Reset(s.timeout)
			}
			if p.last {
				lastSeq = p.seqno
			}

		case <-timer.C:
			return unreachable(s.chain, fmt.Sprintf("no ack for packet %d within %s", unacked[0].seqno, s.timeout)), nil

		case r := <-s.acks:
			if r.err != nil {
				if ctx.Err() != nil {
					return res, ctx.Err()
				}
				if errors.Is(r.err, io.EOF) {
					return unreachable(s.chain, "stream ended without a final ack"), nil
				}
				return unreachable(s.chain, "stream broke: "+r.err.Error()), nil
			}
			ack := r.ack
			if len(ack.GetStatuses()) == 0 || ack.GetStatuses()[0].GetNodeId() != s.chain[0].ID {
				return unreachable(s.chain, fmt.Sprintf("malformed ack for packet %d", ack.GetSeqno())), nil
			}
			statuses := s.mapStatuses(ack.GetStatuses())
			if !allOK(statuses) {
				// An error ack ends the write whatever its seqno.
				return Result{Statuses: statuses, Final: lastSeq >= 0 && ack.GetSeqno() == lastSeq}, nil
			}
			if len(unacked) == 0 || ack.GetSeqno() != unacked[0].seqno {
				want := "none"
				if len(unacked) > 0 {
					want = fmt.Sprint(unacked[0].seqno)
				}
				return unreachable(s.chain, fmt.Sprintf("out-of-order ack: got %d, want %s", ack.GetSeqno(), want)), nil
			}
			acked := unacked[0]
			unacked = unacked[1:]
			<-s.slots
			res = Result{Statuses: statuses, Final: acked.last}
			if acked.last {
				return res, nil
			}
			if len(unacked) > 0 {
				timer.Reset(s.timeout)
			} else {
				timer.Stop()
			}
		}
	}
}

func (s *sender) mapStatuses(in []*pb.NodeWriteStatus) []NodeStatus {
	out := make([]NodeStatus, len(in))
	for i, st := range in {
		n := Node{ID: st.GetNodeId()}
		for _, c := range s.chain {
			if c.ID == n.ID {
				n = c
				break
			}
		}
		out[i] = NodeStatus{Node: n, Code: st.GetCode(), SHA256: st.GetSha256(), Message: st.GetMessage()}
	}
	return out
}

func allOK(statuses []NodeStatus) bool {
	for _, st := range statuses {
		if st.Code != pb.WriteStatus_WRITE_STATUS_OK {
			return false
		}
	}
	return true
}

// unreachable is the Result for a remote failure with no error ack: it
// blames chain[0], the only node the sender talks to.
func unreachable(chain []Node, msg string) Result {
	return Result{Statuses: []NodeStatus{{
		Node:    chain[0],
		Code:    pb.WriteStatus_WRITE_STATUS_UNREACHABLE,
		Message: msg,
	}}}
}
