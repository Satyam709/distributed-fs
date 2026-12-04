package metadataclient

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MockClient is an in-memory implementation of Client for testing.
// It supports configurable responses, error injection, and call tracking.
type MockClient struct {
	mu sync.Mutex

	// --- Configurable state ---

	// Files stored by fileID
	Files map[string]*FileInfo
	// Chunks stored by chunkID
	Chunks map[string]ChunkInfo
	// Placements returned by CreateFile, keyed by fileName
	PlacementsByFile map[string][]Placement
	// FileID counter for CreateFile
	nextFileID int
	// MinWriteReplicas and ReplicationFactor are returned by CreateFile and
	// ReplacePipelineNode.
	MinWriteReplicas  int
	ReplicationFactor int
	// ReplacementNodes is the pool ReplacePipelineNode picks from, in order.
	ReplacementNodes []Node
	// CommittedChunks holds the applied CommitChunk calls, by chunk ID.
	CommittedChunks map[string]CommitChunkCall

	// --- Error injection ---

	// If set, CreateFile returns this error
	CreateFileErr error
	// If set, GetFile returns this error
	GetFileErr error
	// If set, ListFiles returns this error
	ListFilesErr error
	// If set, DeleteFile returns this error
	DeleteFileErr error
	// If set, GetChunkLocations returns this error
	GetChunkLocationsErr error

	// If set, CommitFile returns this error
	CommitFileErr error

	// CommitChunkErrs are returned by successive CommitChunk calls, one
	// each; once they run out, calls succeed. A nil entry succeeds.
	CommitChunkErrs []error
	// CommitChunkApplyBeforeErr applies a commit before returning its
	// injected error, as when the response to an applied commit is lost.
	CommitChunkApplyBeforeErr bool
	// ReplacePipelineNodeErrs are returned by successive ReplacePipelineNode
	// calls, one each; once they run out, calls pick from ReplacementNodes.
	ReplacePipelineNodeErrs []error

	// --- Call tracking ---
	CreateFileCalls          []createFileCall
	GetFileCalls             []string
	GetFileByNameCalls       []string
	DeleteFileCalls          []string
	CommitFileCalls          []commitFileCall
	CommitChunkCalls         []CommitChunkCall
	ReplacePipelineNodeCalls []ReplacePipelineNodeCall
}

type createFileCall struct {
	FileName  string
	FileSize  int64
	ChunkSize int64
	ChunkIDs  []string
}

type commitFileCall struct {
	FileID   string
	FileSize int64
	Checksum []byte
}

// CommitChunkCall records a CommitChunk invocation.
type CommitChunkCall struct {
	ChunkID string
	FileID  string
	NodeIDs []string
	SHA256  []byte
	Size    int64
}

// ReplacePipelineNodeCall records a ReplacePipelineNode invocation.
type ReplacePipelineNodeCall struct {
	ChunkID string
	FileID  string
	Exclude []string
	Count   int
}

// NewMockClient creates a MockClient with empty state.
func NewMockClient() *MockClient {
	return &MockClient{
		Files:             make(map[string]*FileInfo),
		Chunks:            make(map[string]ChunkInfo),
		PlacementsByFile:  make(map[string][]Placement),
		MinWriteReplicas:  2,
		ReplicationFactor: 3,
		CommittedChunks:   make(map[string]CommitChunkCall),
	}
}

func (m *MockClient) CreateFile(_ context.Context, fileID, fileName string, fileSize int64, chunkSize int64, chunkIDs []string) (CreateFileResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.CreateFileCalls = append(m.CreateFileCalls, createFileCall{
		FileName: fileName, FileSize: fileSize, ChunkSize: chunkSize, ChunkIDs: chunkIDs,
	})

	if m.CreateFileErr != nil {
		return CreateFileResult{}, m.CreateFileErr
	}

	m.nextFileID++
	if fileID == "" {
		fileID = fmt.Sprintf("file-%03d", m.nextFileID)
	}

	m.Files[fileID] = &FileInfo{
		FileID:    fileID,
		FileName:  fileName,
		FileSize:  fileSize,
		ChunkSize: chunkSize,
		ChunkIDs:  chunkIDs,
		Status:    "creating",
	}

	placements := m.PlacementsByFile[fileName]
	if placements == nil {
		// Auto-generate default placements: the same 3-node pipeline per chunk
		for _, cid := range chunkIDs {
			placements = append(placements, Placement{
				ChunkID: cid,
				Pipeline: []Node{
					{ID: "storage-node-1", Addr: "storage-node-1:4000"},
					{ID: "storage-node-2", Addr: "storage-node-2:4000"},
					{ID: "storage-node-3", Addr: "storage-node-3:4000"},
				},
			})
		}
	}

	return CreateFileResult{
		FileID:            fileID,
		Placements:        placements,
		MinWriteReplicas:  m.MinWriteReplicas,
		ReplicationFactor: m.ReplicationFactor,
	}, nil
}

func (m *MockClient) CommitChunk(_ context.Context, chunkID, fileID string, nodeIDs []string, sha []byte, size int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	call := CommitChunkCall{
		ChunkID: chunkID, FileID: fileID, NodeIDs: slices.Clone(nodeIDs), SHA256: slices.Clone(sha), Size: size,
	}
	m.CommitChunkCalls = append(m.CommitChunkCalls, call)

	var injected error
	if len(m.CommitChunkErrs) > 0 {
		injected = m.CommitChunkErrs[0]
		m.CommitChunkErrs = m.CommitChunkErrs[1:]
	}
	if injected != nil && !m.CommitChunkApplyBeforeErr {
		return injected
	}

	// Like the FSM: a re-commit with the same content unions the nodes.
	if prev, ok := m.CommittedChunks[chunkID]; ok {
		if !bytes.Equal(prev.SHA256, sha) {
			return status.Errorf(codes.AlreadyExists, "mock: chunk %s has a different checksum", chunkID)
		}
		prev.NodeIDs = slices.Clone(prev.NodeIDs)
		for _, id := range nodeIDs {
			if !slices.Contains(prev.NodeIDs, id) {
				prev.NodeIDs = append(prev.NodeIDs, id)
			}
		}
		call = prev
	}
	m.CommittedChunks[chunkID] = call
	return injected
}

func (m *MockClient) ReplacePipelineNode(_ context.Context, chunkID, fileID string, exclude []string, count int) ([]Node, int, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.ReplacePipelineNodeCalls = append(m.ReplacePipelineNodeCalls, ReplacePipelineNodeCall{
		ChunkID: chunkID, FileID: fileID, Exclude: slices.Clone(exclude), Count: count,
	})

	if len(m.ReplacePipelineNodeErrs) > 0 {
		err := m.ReplacePipelineNodeErrs[0]
		m.ReplacePipelineNodeErrs = m.ReplacePipelineNodeErrs[1:]
		if err != nil {
			return nil, 0, 0, err
		}
	}

	if count <= 0 || count > m.ReplicationFactor {
		count = m.ReplicationFactor
	}
	var nodes []Node
	for _, n := range m.ReplacementNodes {
		if len(nodes) < count && !slices.Contains(exclude, n.ID) {
			nodes = append(nodes, n)
		}
	}
	if len(nodes) == 0 {
		return nil, 0, 0, status.Errorf(codes.ResourceExhausted, "mock: no storage node available for chunk %s", chunkID)
	}
	return nodes, m.MinWriteReplicas, m.ReplicationFactor, nil
}

func (m *MockClient) GetFile(_ context.Context, fileID string) (*FileInfo, []ChunkInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.GetFileCalls = append(m.GetFileCalls, fileID)

	if m.GetFileErr != nil {
		return nil, nil, m.GetFileErr
	}

	fi, ok := m.Files[fileID]
	if !ok {
		return nil, nil, fmt.Errorf("mock: file %q not found", fileID)
	}

	var chunks []ChunkInfo
	for _, cid := range fi.ChunkIDs {
		if c, exists := m.Chunks[cid]; exists {
			chunks = append(chunks, c)
		}
	}
	return fi, chunks, nil
}

func (m *MockClient) GetFileByName(_ context.Context, fileName string) (*FileInfo, []ChunkInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.GetFileByNameCalls = append(m.GetFileByNameCalls, fileName)

	if m.GetFileErr != nil {
		return nil, nil, m.GetFileErr
	}

	for _, fi := range m.Files {
		if fi.FileName == fileName {
			var chunks []ChunkInfo
			for _, cid := range fi.ChunkIDs {
				if c, exists := m.Chunks[cid]; exists {
					chunks = append(chunks, c)
				}
			}
			return fi, chunks, nil
		}
	}
	return nil, nil, status.Errorf(codes.NotFound, "mock: file %q not found", fileName)
}

func (m *MockClient) ListFiles(_ context.Context, prefix string) ([]FileInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.ListFilesErr != nil {
		return nil, m.ListFilesErr
	}

	var result []FileInfo
	for _, fi := range m.Files {
		if strings.HasPrefix(fi.FileName, prefix) {
			result = append(result, *fi)
		}
	}
	// Match the server, which returns files sorted by name.
	slices.SortFunc(result, func(a, b FileInfo) int { return strings.Compare(a.FileName, b.FileName) })
	return result, nil
}

func (m *MockClient) DeleteFile(_ context.Context, fileID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.DeleteFileCalls = append(m.DeleteFileCalls, fileID)

	if m.DeleteFileErr != nil {
		return m.DeleteFileErr
	}

	delete(m.Files, fileID)
	return nil
}

func (m *MockClient) GetChunkLocations(_ context.Context, chunkID string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.GetChunkLocationsErr != nil {
		return nil, m.GetChunkLocationsErr
	}

	if c, ok := m.Chunks[chunkID]; ok {
		return c.Replicas, nil
	}
	return nil, fmt.Errorf("mock: chunk %q not found", chunkID)
}

func (m *MockClient) CommitFile(_ context.Context, fileID string, fileSize int64, checksum []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.CommitFileCalls = append(m.CommitFileCalls, commitFileCall{
		FileID: fileID, FileSize: fileSize, Checksum: checksum,
	})

	if m.CommitFileErr != nil {
		return m.CommitFileErr
	}

	if fi, ok := m.Files[fileID]; ok {
		fi.Status = "complete"
	}
	return nil
}

func (m *MockClient) Close() error {
	return nil
}
