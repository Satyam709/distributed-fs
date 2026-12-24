package pipeline

import (
	"errors"
	"fmt"
	"io"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	wire "github.com/satyam709/distributed-fs/internal/pipeline"
	"google.golang.org/grpc/status"
)

// pending is a packet received but not yet acked upstream.
type pending struct {
	seqno   int64
	last    bool
	written bool
	final   *pb.NodeWriteStatus   // own outcome, set when the last packet is written
	ds      []*pb.NodeWriteStatus // statuses of the downstream ack, once it arrived
}

// coordinate runs the write until it ends. It acks every packet upstream,
// in seqno order, once it is written locally and acked downstream, and
// returns the ack that ends the stream (final or error), or nil with the
// error of a lost upstream stream.
//
// toWrite and toForward never fill: a packet stays in them only while it
// is unacked upstream, and receive holds a window slot for each of those.
func (r *run) coordinate() (*pb.WriteAck, error) {
	var (
		queue  []*pending // received, not yet acked upstream
		dsWait []*pending // forwarded, not yet acked downstream
		next   int64      // seqno of the next packet from upstream
		lastIn bool       // the last packet arrived
		// dsFail holds the downstream failure statuses once the last packet
		// arrived; the final ack then carries them after this node's own.
		dsFail []*pb.NodeWriteStatus
		dsDone bool // the downstream outcome is known; later events are moot
	)
	timeout := r.st.cfg.AckTimeout
	hasDS := len(r.hdr.GetDownstream()) > 0
	// dsTimeout scales with the downstream length so that the deepest
	// waiter of the chain times out first (see wire.ChainAckTimeout).
	dsTimeout := wire.ChainAckTimeout(timeout, len(r.hdr.GetDownstream()))

	// dsTimer runs while a forwarded packet awaits its downstream ack.
	dsTimer := time.NewTimer(dsTimeout)
	dsTimer.Stop()
	defer dsTimer.Stop()
	// idle runs mid-chunk while nothing is owed upstream: the upstream
	// should be sending. It never runs while a packet is unacked upstream,
	// which covers every packet still awaiting a downstream ack, so a
	// stalled downstream is left to dsTimer and a healthy upstream that
	// stopped at a full window is never blamed for its silence.
	idle := time.NewTimer(timeout)
	idleArmed := true
	defer idle.Stop()

	inProgress := func() int64 {
		switch {
		case len(queue) > 0:
			return queue[0].seqno
		case next > 0:
			return next
		default:
			return -1
		}
	}
	// downstreamFailed ends the write before the last packet arrived;
	// after it, the failure waits for this node's final outcome (R1).
	downstreamFailed := func(fail []*pb.NodeWriteStatus) *pb.WriteAck {
		dsTimer.Stop()
		if !lastIn {
			aborted := r.st.own(pb.WriteStatus_WRITE_STATUS_ABORTED, "downstream failed")
			return newAck(inProgress(), append([]*pb.NodeWriteStatus{aborted}, fail...)...)
		}
		dsFail, dsDone = fail, true
		return nil
	}

	for {
		select {
		case <-r.ctx.Done():
			if err := r.up.Context().Err(); err != nil {
				return nil, status.FromContextError(err).Err()
			}
			return newAck(inProgress(), r.st.own(pb.WriteStatus_WRITE_STATUS_STALE_GENERATION, "superseded by a newer generation")), nil

		case ev := <-r.received:
			switch {
			case errors.Is(ev.err, io.EOF):
				return newAck(inProgress(), r.st.own(pb.WriteStatus_WRITE_STATUS_ERROR, "upstream closed the stream before the last packet")), nil
			case ev.err != nil:
				return nil, ev.err
			case ev.bad != nil:
				return newAck(next, ev.bad), nil
			}
			p := &pending{seqno: next, last: ev.pkt.GetLast()}
			queue = append(queue, p)
			next++
			lastIn = p.last
			r.toWrite <- ev.pkt
			if hasDS {
				r.toForward <- ev.pkt
				dsWait = append(dsWait, p)
				if len(dsWait) == 1 {
					dsTimer.Reset(dsTimeout)
				}
			}

		case w := <-r.written:
			// Packets are written in order: w is for the first unwritten one.
			var p *pending
			for _, q := range queue {
				if !q.written {
					p = q
					break
				}
			}
			if w.failed != nil {
				return newAck(p.seqno, w.failed), nil
			}
			p.written, p.final = true, w.final

		case ev := <-r.dsEvents:
			if dsDone {
				break
			}
			if fail := r.checkDownstream(ev, dsWait); fail != nil {
				if ack := downstreamFailed(fail); ack != nil {
					return ack, nil
				}
				break
			}
			p := dsWait[0]
			dsWait = dsWait[1:]
			p.ds = ev.ack.GetStatuses()
			dsDone = p.last
			if len(dsWait) > 0 {
				dsTimer.Reset(dsTimeout)
			} else {
				dsTimer.Stop()
			}

		case <-dsTimer.C:
			fail := r.unreachable(fmt.Sprintf("no ack for packet %d within %s", dsWait[0].seqno, dsTimeout))
			if ack := downstreamFailed(fail); ack != nil {
				return ack, nil
			}

		case <-idle.C:
			return newAck(inProgress(), r.st.own(pb.WriteStatus_WRITE_STATUS_ABORTED, fmt.Sprintf("no packet from upstream within %s", timeout))), nil
		}

		// Ack upstream every packet that is ready, in order.
		for len(queue) > 0 {
			if dsFail != nil {
				// Only the final ack is left: this node's outcome, then
				// the downstream failure.
				last := queue[len(queue)-1]
				if last.final == nil {
					break
				}
				return newAck(last.seqno, append([]*pb.NodeWriteStatus{last.final}, dsFail...)...), nil
			}
			p := queue[0]
			if !p.written || (hasDS && p.ds == nil) {
				break
			}
			if p.last {
				return newAck(p.seqno, append([]*pb.NodeWriteStatus{p.final}, p.ds...)...), nil
			}
			ok := r.st.own(pb.WriteStatus_WRITE_STATUS_OK, "")
			if err := r.up.Send(newAck(p.seqno, append([]*pb.NodeWriteStatus{ok}, p.ds...)...)); err != nil {
				return nil, err
			}
			queue = queue[1:]
			<-r.slots
		}

		if wantIdle := !lastIn && len(queue) == 0; wantIdle != idleArmed {
			if wantIdle {
				idle.Reset(timeout)
			} else {
				idle.Stop()
			}
			idleArmed = wantIdle
		}
	}
}

// checkDownstream returns nil for an all-OK ack of the oldest packet in
// wait, and otherwise the statuses that report the downstream failure: a
// downstream error ack as-is, or UNREACHABLE for the next node when its
// stream broke or its ack is malformed or out of order.
func (r *run) checkDownstream(ev dsEvent, wait []*pending) []*pb.NodeWriteStatus {
	switch {
	case errors.Is(ev.err, io.EOF):
		return r.unreachable("stream ended without a final ack")
	case ev.err != nil:
		return r.unreachable(ev.err.Error())
	}
	statuses := ev.ack.GetStatuses()
	if len(statuses) == 0 || statuses[0].GetNodeId() != r.hdr.GetDownstream()[0].GetNodeId() {
		return r.unreachable(fmt.Sprintf("malformed ack for packet %d", ev.ack.GetSeqno()))
	}
	for _, s := range statuses {
		if s.GetCode() != pb.WriteStatus_WRITE_STATUS_OK {
			return statuses
		}
	}
	if len(wait) == 0 || ev.ack.GetSeqno() != wait[0].seqno {
		return r.unreachable(fmt.Sprintf("out-of-order ack for packet %d", ev.ack.GetSeqno()))
	}
	return nil
}

// unreachable reports the next node as unreachable.
func (r *run) unreachable(msg string) []*pb.NodeWriteStatus {
	return []*pb.NodeWriteStatus{{
		NodeId:  r.hdr.GetDownstream()[0].GetNodeId(),
		Code:    pb.WriteStatus_WRITE_STATUS_UNREACHABLE,
		Message: msg,
	}}
}
