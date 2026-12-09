package pipeline

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
)

// Node is one storage node of a write chain.
type Node struct{ ID, Addr string }

// NodeStatus is one node's outcome as reported in an ack.
type NodeStatus struct {
	Node    Node
	Code    pb.WriteStatus
	SHA256  []byte
	Message string
}

// Blames reports whether c blames the node it names. OK and ABORTED never
// do; neither does UNSPECIFIED.
func Blames(c pb.WriteStatus) bool {
	switch c {
	case pb.WriteStatus_WRITE_STATUS_ERROR,
		pb.WriteStatus_WRITE_STATUS_CHECKSUM_MISMATCH,
		pb.WriteStatus_WRITE_STATUS_NO_SPACE,
		pb.WriteStatus_WRITE_STATUS_CONFLICT,
		pb.WriteStatus_WRITE_STATUS_STALE_GENERATION,
		pb.WriteStatus_WRITE_STATUS_UNREACHABLE:
		return true
	default:
		return false
	}
}

// Result is the outcome of a Send.
type Result struct {
	// Statuses come from the last ack received, mapped to chain nodes by ID.
	Statuses []NodeStatus
	// Final means the final ack (for the last packet) was received.
	Final bool

	// chain is the chain Send wrote to; Err checks every node of it. A
	// Result built elsewhere leaves it nil and Err checks Statuses instead.
	chain []Node
}

// Confirmed returns the nodes that committed the chunk with content sha:
// the final ack reports them OK with an equal sha256.
func (r Result) Confirmed(sha []byte) []Node {
	if !r.Final || len(sha) == 0 {
		return nil
	}
	var out []Node
	for _, s := range r.Statuses {
		if s.Code == pb.WriteStatus_WRITE_STATUS_OK && bytes.Equal(s.SHA256, sha) {
			out = append(out, s.Node)
		}
	}
	return out
}

// Blamed returns the nodes whose status blames them.
func (r Result) Blamed() []Node {
	var out []Node
	for _, s := range r.Statuses {
		if Blames(s.Code) {
			out = append(out, s.Node)
		}
	}
	return out
}

// Err returns nil only if every chain node is confirmed: the final ack
// reports each of them OK with the same non-empty sha256. It is meant for
// logging.
func (r Result) Err() error {
	if r.Final && r.allConfirmed() {
		return nil
	}
	parts := make([]string, len(r.Statuses))
	for i, s := range r.Statuses {
		parts[i] = s.Node.ID + "=" + strings.TrimPrefix(s.Code.String(), "WRITE_STATUS_")
		if s.Message != "" {
			parts[i] += " (" + s.Message + ")"
		}
	}
	state := "not finalized"
	if r.Final {
		state = "not confirmed by every node"
	}
	if len(parts) == 0 {
		return errors.New("pipeline: write " + state + ": no statuses")
	}
	return fmt.Errorf("pipeline: write %s: %s", state, strings.Join(parts, ", "))
}

func (r Result) allConfirmed() bool {
	if len(r.Statuses) == 0 {
		return false
	}
	sha := r.Statuses[0].SHA256
	if len(sha) == 0 {
		return false
	}
	confirmed := make(map[string]bool, len(r.Statuses))
	for _, n := range r.Confirmed(sha) {
		confirmed[n.ID] = true
	}
	want := r.chain
	if want == nil {
		want = make([]Node, len(r.Statuses))
		for i, s := range r.Statuses {
			want[i] = s.Node
		}
	}
	for _, n := range want {
		if !confirmed[n.ID] {
			return false
		}
	}
	return true
}
