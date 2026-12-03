package storageclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/pipeline"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// GRPCClient implements Client using gRPC with connection pooling.
type GRPCClient struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn // addr → connection
	opts  pipeline.Options
}

// NewGRPCClient creates a storage client whose WriteChunk calls use opts.
// Zero option values mean the pipeline defaults.
func NewGRPCClient(opts pipeline.Options) *GRPCClient {
	return &GRPCClient{
		conns: make(map[string]*grpc.ClientConn),
		opts:  opts,
	}
}

// getOrDial returns a cached connection or dials a new one.
func (g *GRPCClient) getOrDial(addr string) (pb_storage.StorageServiceClient, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if conn, ok := g.conns[addr]; ok {
		return pb_storage.NewStorageServiceClient(conn), nil
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("storageclient: failed to connect to %s: %w", addr, err)
	}
	g.conns[addr] = conn
	return pb_storage.NewStorageServiceClient(conn), nil
}

// WriteChunk dials chain[0] and sends data through the chain with
// pipeline.Send.
func (g *GRPCClient) WriteChunk(ctx context.Context, chain []pipeline.Node, h pipeline.Header, data []byte) (pipeline.Result, error) {
	if len(chain) == 0 {
		return pipeline.Result{}, errors.New("storageclient: WriteChunk: empty chain")
	}
	client, err := g.getOrDial(chain[0].Addr)
	if err != nil {
		return pipeline.Result{}, err
	}
	return pipeline.Send(ctx, client, chain, h, pipeline.BytesSource(data), g.opts)
}

func (g *GRPCClient) GetChunk(ctx context.Context, addr string, chunkID string) ([]byte, error) {
	client, err := g.getOrDial(addr)
	if err != nil {
		return nil, err
	}

	stream, err := client.GetChunk(ctx, &pb_storage.GetChunkRequest{ChunkId: chunkID})
	if err != nil {
		return nil, fmt.Errorf("storageclient: GetChunk stream open failed: %w", err)
	}

	var chunkData []byte
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("storageclient: GetChunk recv failed: %w", err)
		}
		chunkData = append(chunkData, resp.GetData()...)
	}

	return chunkData, nil
}

// Close shuts down all pooled connections.
func (g *GRPCClient) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	var firstErr error
	for addr, conn := range g.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("storageclient: failed to close connection to %s: %w", addr, err)
		}
	}
	g.conns = make(map[string]*grpc.ClientConn)
	return firstErr
}
