package metadataclient

import (
	"context"
	"fmt"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/leaderclient"
	"github.com/satyam709/distributed-fs/internal/retry"
)

// GRPCClient implements Client using the generated MetadataService gRPC stub
// backed by a LeaderAwareClient that handles leader redirection, address
// rotation, and retry transparently.
type GRPCClient struct {
	lc         *leaderclient.LeaderAwareClient
	metaClient pb_meta.MetadataServiceClient
	rpcTimeout time.Duration
}

// NewGRPCClient creates a metadata client that connects to the first
// reachable address from seedAddrs. The retry policy controls backoff
// behaviour for connectivity failures; leader redirects are followed
// immediately without consuming a retry attempt.
func NewGRPCClient(seedAddrs []string, rp retry.Policy, rpcTimeout time.Duration) (*GRPCClient, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	lc, err := leaderclient.New(ctx, seedAddrs, rp)
	if err != nil {
		return nil, fmt.Errorf("metadataclient: %w", err)
	}
	return &GRPCClient{
		lc:         lc,
		metaClient: pb_meta.NewMetadataServiceClient(lc),
		rpcTimeout: rpcTimeout,
	}, nil
}

// Close shuts down the underlying leader-aware connection.
func (g *GRPCClient) Close() error {
	return g.lc.Close()
}

// CreateFile registers a new file with the metadata service and returns
// each chunk's write pipeline and the write quorum.
func (g *GRPCClient) CreateFile(ctx context.Context, fileID, fileName string, fileSize int64, chunkSize int64, chunkIDs []string) (CreateFileResult, error) {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	resp, err := g.metaClient.CreateFile(ctx, &pb_meta.CreateFileRequest{
		FileId:    fileID,
		FileName:  fileName,
		FileSize:  fileSize,
		ChunkSize: chunkSize,
		ChunkIds:  chunkIDs,
	})
	if err != nil {
		return CreateFileResult{}, fmt.Errorf("metadataclient: CreateFile RPC failed: %w", err)
	}

	placements := make([]Placement, 0, len(resp.GetPlacements()))
	for _, p := range resp.GetPlacements() {
		chain := make([]Node, 0, 1+len(p.GetReplicas()))
		if p.GetPrimary() != nil {
			chain = append(chain, protoToNode(p.GetPrimary()))
		}
		chain = append(chain, protoToNodes(p.GetReplicas())...)
		placements = append(placements, Placement{ChunkID: p.GetChunkId(), Pipeline: chain})
	}
	return CreateFileResult{
		FileID:            resp.GetFileId(),
		Placements:        placements,
		MinWriteReplicas:  int(resp.GetMinWriteReplicas()),
		ReplicationFactor: int(resp.GetReplicationFactor()),
	}, nil
}

// CommitChunk records the nodes that stored a chunk with the given content.
func (g *GRPCClient) CommitChunk(ctx context.Context, chunkID, fileID string, nodeIDs []string, sha []byte, size int64) error {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	_, err := g.metaClient.CommitChunk(ctx, &pb_meta.CommitChunkRequest{
		ChunkId:        chunkID,
		FileId:         fileID,
		ConfirmedNodes: nodeIDs,
		Checksum:       sha,
		Size:           size,
	})
	if err != nil {
		return fmt.Errorf("metadataclient: CommitChunk RPC failed: %w", err)
	}
	return nil
}

// ReplacePipelineNode asks for up to count nodes, outside exclude, to
// rebuild a chunk's write pipeline.
func (g *GRPCClient) ReplacePipelineNode(ctx context.Context, chunkID, fileID string, exclude []string, count int) ([]Node, int, int, error) {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	resp, err := g.metaClient.ReplacePipelineNode(ctx, &pb_meta.ReplacePipelineNodeRequest{
		ChunkId:        chunkID,
		FileId:         fileID,
		ExcludeNodeIds: exclude,
		Count:          int32(count),
	})
	if err != nil {
		return nil, 0, 0, fmt.Errorf("metadataclient: ReplacePipelineNode RPC failed: %w", err)
	}
	return protoToNodes(resp.GetNodes()), int(resp.GetMinWriteReplicas()), int(resp.GetReplicationFactor()), nil
}

// GetFile returns file metadata and all chunk records with current replica
// locations for the given file ID.
func (g *GRPCClient) GetFile(ctx context.Context, fileID string) (*FileInfo, []ChunkInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	resp, err := g.metaClient.GetFile(ctx, &pb_meta.GetFileRequest{FileId: fileID})
	if err != nil {
		return nil, nil, fmt.Errorf("metadataclient: GetFile RPC failed: %w", err)
	}

	fi, chunks := fileResponseToInfo(resp)
	return fi, chunks, nil
}

// GetFileByName returns file metadata and chunk locations for the complete
// file with the given name, using the server-side name index (StatFile).
func (g *GRPCClient) GetFileByName(ctx context.Context, fileName string) (*FileInfo, []ChunkInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	resp, err := g.metaClient.StatFile(ctx, &pb_meta.StatFileRequest{FileName: fileName})
	if err != nil {
		return nil, nil, fmt.Errorf("metadataclient: StatFile RPC failed: %w", err)
	}
	fi, chunks := fileResponseToInfo(resp)
	return fi, chunks, nil
}

// ListFiles returns all complete files whose names start with the given
// prefix, sorted by name. It follows next_page_token until the server
// reports the last page, and fails if the server repeats a token (which
// would otherwise page forever).
func (g *GRPCClient) ListFiles(ctx context.Context, prefix string) ([]FileInfo, error) {
	var files []FileInfo
	token := ""
	seen := map[string]bool{}
	for {
		resp, err := g.listFilesPage(ctx, prefix, token)
		if err != nil {
			return nil, err
		}
		for _, f := range resp.GetFiles() {
			files = append(files, *protoToFileInfo(f))
		}
		token = resp.GetNextPageToken()
		if token == "" {
			return files, nil
		}
		if seen[token] {
			return nil, fmt.Errorf("metadataclient: ListFiles: server repeated page token %q", token)
		}
		seen[token] = true
	}
}

// listFilesPage fetches one ListFiles page with its own RPC timeout.
func (g *GRPCClient) listFilesPage(ctx context.Context, prefix, token string) (*pb_meta.ListFilesResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	resp, err := g.metaClient.ListFiles(ctx, &pb_meta.ListFilesRequest{Prefix: prefix, PageToken: token})
	if err != nil {
		return nil, fmt.Errorf("metadataclient: ListFiles RPC failed: %w", err)
	}
	return resp, nil
}

// DeleteFile marks a file as deleted in the metadata service.
func (g *GRPCClient) DeleteFile(ctx context.Context, fileID string) error {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	_, err := g.metaClient.DeleteFile(ctx, &pb_meta.DeleteFileRequest{FileId: fileID})
	if err != nil {
		return fmt.Errorf("metadataclient: DeleteFile RPC failed: %w", err)
	}
	return nil
}

// GetChunkLocations returns the gRPC addresses of live storage nodes
// holding replicas of the given chunk.
func (g *GRPCClient) GetChunkLocations(ctx context.Context, chunkID string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	resp, err := g.metaClient.GetChunkLocations(ctx, &pb_meta.GetChunkLocationsRequest{ChunkId: chunkID})
	if err != nil {
		return nil, fmt.Errorf("metadataclient: GetChunkLocations RPC failed: %w", err)
	}

	addrs := make([]string, 0, len(resp.GetNodes()))
	for _, n := range resp.GetNodes() {
		addrs = append(addrs, n.GetAddress())
	}
	return addrs, nil
}

// CommitFile transitions a file from "creating" to "complete" status.
func (g *GRPCClient) CommitFile(ctx context.Context, fileID string, fileSize int64, checksum []byte) error {
	ctx, cancel := context.WithTimeout(ctx, g.rpcTimeout)
	defer cancel()

	_, err := g.metaClient.CommitFile(ctx, &pb_meta.CommitFileRequest{
		FileId:   fileID,
		FileSize: fileSize,
		Checksum: checksum,
	})
	if err != nil {
		return fmt.Errorf("metadataclient: CommitFile RPC failed: %w", err)
	}
	return nil
}

// fileResponseToInfo converts a GetFile/StatFile response into the file
// record and its chunk list.
func fileResponseToInfo(resp *pb_meta.GetFileResponse) (*FileInfo, []ChunkInfo) {
	chunks := make([]ChunkInfo, 0, len(resp.GetChunks()))
	for _, c := range resp.GetChunks() {
		chunks = append(chunks, protoToChunkInfo(c))
	}
	return protoToFileInfo(resp.GetFile()), chunks
}

// protoToFileInfo converts a protobuf FileInfo message into the internal
// representation. Returns nil when the input is nil.
func protoToFileInfo(f *pb_meta.FileInfo) *FileInfo {
	if f == nil {
		return nil
	}
	return &FileInfo{
		FileID:    f.GetFileId(),
		FileName:  f.GetFileName(),
		FileSize:  f.GetFileSize(),
		ChunkSize: f.GetChunkSize(),
		ChunkIDs:  f.GetChunkIds(),
		Status:    f.GetStatus(),
		CreatedAt: f.GetCreatedAt(),
	}
}

func protoToNode(n *pb_meta.NodeInfo) Node {
	return Node{ID: n.GetNodeId(), Addr: n.GetAddress()}
}

func protoToNodes(in []*pb_meta.NodeInfo) []Node {
	out := make([]Node, 0, len(in))
	for _, n := range in {
		out = append(out, protoToNode(n))
	}
	return out
}

// protoToChunkInfo converts a protobuf ChunkInfo message into the internal
// representation.
func protoToChunkInfo(c *pb_meta.ChunkInfo) ChunkInfo {
	return ChunkInfo{
		ChunkID:    c.GetChunkId(),
		FileID:     c.GetFileId(),
		ChunkIndex: int(c.GetChunkIndex()),
		Size:       c.GetSize(),
		Checksum:   c.GetChecksum(),
		Replicas:   c.GetReplicas(),
	}
}
