package storageclient

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"

	pb "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/pipeline"
)

// MockClient is an in-memory implementation of Client for testing.
// It stores chunk data and supports failure injection.
type MockClient struct {
	mu sync.Mutex

	// Stored chunks: key = "addr:chunkID", value = data
	Chunks map[string][]byte

	// Track all WriteChunk calls for verification
	WriteCalls []WriteCall

	// Track all GetChunk calls for verification
	GetCalls []GetCall

	// FailNode makes a node, by ID, fail WriteChunk with its Code while
	// Times > 0 (decremented each time the node fails a write).
	// CHECKSUM_MISMATCH is reported in the final ack, as a node detects it
	// once the whole chunk arrived; any other code is an error ack that
	// ends the write mid-stream at the first failing node of the chain.
	FailNode map[string]FailSpec

	// Error injection: if a chunkID is in this set, GetChunk returns an error
	GetFailChunks map[string]int // chunkID → remaining failures

	// Error injection: if an addr is in this set, GetChunk to it fails
	FailAddrs map[string]bool
}

// FailSpec is an injected WriteChunk failure of one node.
type FailSpec struct {
	Code  pb.WriteStatus
	Times int
}

// WriteCall records a single WriteChunk invocation.
type WriteCall struct {
	Chain  []pipeline.Node
	Header pipeline.Header
}

// GetCall records a single GetChunk invocation.
type GetCall struct {
	Addr    string
	ChunkID string
}

// NewMockClient creates a MockClient with empty state.
func NewMockClient() *MockClient {
	return &MockClient{
		Chunks:        make(map[string][]byte),
		FailNode:      make(map[string]FailSpec),
		GetFailChunks: make(map[string]int),
		FailAddrs:     make(map[string]bool),
	}
}

// WriteChunk simulates the pipeline. Nodes that succeed store data and
// report OK with sha256(data) in the final ack.
func (m *MockClient) WriteChunk(ctx context.Context, chain []pipeline.Node, h pipeline.Header, data []byte) (pipeline.Result, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.WriteCalls = append(m.WriteCalls, WriteCall{Chain: slices.Clone(chain), Header: h})

	if err := ctx.Err(); err != nil {
		return pipeline.Result{}, err
	}
	if len(chain) == 0 {
		return pipeline.Result{}, errors.New("mock: empty chain")
	}

	// An error ack from the first node failing mid-stream ends the write.
	for i, n := range chain {
		spec, ok := m.FailNode[n.ID]
		if !ok || spec.Times <= 0 || spec.Code == pb.WriteStatus_WRITE_STATUS_CHECKSUM_MISMATCH {
			continue
		}
		m.consumeFailure(n.ID)
		statuses := make([]pipeline.NodeStatus, 0, i+1)
		for _, up := range chain[:i] {
			statuses = append(statuses, pipeline.NodeStatus{Node: up, Code: pb.WriteStatus_WRITE_STATUS_OK})
		}
		statuses = append(statuses, pipeline.NodeStatus{Node: n, Code: spec.Code, Message: "mock: injected failure"})
		return pipeline.Result{Statuses: statuses}, nil
	}

	// The final ack: every node reports, failing or not.
	sum := sha256.Sum256(data)
	statuses := make([]pipeline.NodeStatus, 0, len(chain))
	for _, n := range chain {
		if spec, ok := m.FailNode[n.ID]; ok && spec.Times > 0 {
			m.consumeFailure(n.ID)
			statuses = append(statuses, pipeline.NodeStatus{Node: n, Code: spec.Code, Message: "mock: injected failure"})
			continue
		}
		m.Chunks[n.Addr+":"+h.ChunkID] = slices.Clone(data)
		statuses = append(statuses, pipeline.NodeStatus{Node: n, Code: pb.WriteStatus_WRITE_STATUS_OK, SHA256: sum[:]})
	}
	return pipeline.Result{Statuses: statuses, Final: true}, nil
}

func (m *MockClient) consumeFailure(nodeID string) {
	spec := m.FailNode[nodeID]
	spec.Times--
	m.FailNode[nodeID] = spec
}

func (m *MockClient) GetChunk(_ context.Context, addr string, chunkID string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.GetCalls = append(m.GetCalls, GetCall{
		Addr:    addr,
		ChunkID: chunkID,
	})

	if m.FailAddrs[addr] {
		return nil, fmt.Errorf("mock: storage node %s is unreachable", addr)
	}

	if remaining, ok := m.GetFailChunks[chunkID]; ok && remaining > 0 {
		m.GetFailChunks[chunkID] = remaining - 1
		return nil, fmt.Errorf("mock: GetChunk failed for chunk %s (injected failure)", chunkID)
	}

	key := addr + ":" + chunkID
	data, ok := m.Chunks[key]
	if !ok {
		return nil, fmt.Errorf("mock: chunk %s not found on %s", chunkID, addr)
	}

	dataCopy := make([]byte, len(data))
	copy(dataCopy, data)
	return dataCopy, nil
}

func (m *MockClient) Close() error {
	return nil
}
