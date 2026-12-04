package console

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/leaderclient"
	"github.com/satyam709/distributed-fs/internal/retry"
)

// Backend is what the console needs from the metadata service.
type Backend interface {
	ClusterStatus(ctx context.Context) (*pb_meta.ClusterStatusResponse, error)
	ListRepairJobs(ctx context.Context, status string, limit int32) (*pb_meta.ListRepairJobsResponse, error)
	FileLayout(ctx context.Context, fileID string) (*pb_meta.FileLayoutResponse, error)
	ListFiles(ctx context.Context, prefix, after string, limit int32) (*pb_meta.ListFilesResponse, error)
	DrainNode(ctx context.Context, nodeID string) error
}

// rpcTimeout bounds each metadata RPC, including leader redirects and retries.
const rpcTimeout = 10 * time.Second

// GRPCBackend implements Backend over gRPC. It follows the metadata leader
// through internal/leaderclient.
type GRPCBackend struct {
	lc    *leaderclient.LeaderAwareClient
	admin pb_meta.AdminServiceClient
	meta  pb_meta.MetadataServiceClient
}

var _ Backend = (*GRPCBackend)(nil)

// NewGRPCBackend connects to the first reachable address in metaAddrs.
func NewGRPCBackend(ctx context.Context, metaAddrs []string) (*GRPCBackend, error) {
	lc, err := leaderclient.New(ctx, metaAddrs, retry.DefaultPolicy())
	if err != nil {
		return nil, fmt.Errorf("console: %w", err)
	}
	return &GRPCBackend{
		lc:    lc,
		admin: pb_meta.NewAdminServiceClient(lc),
		meta:  pb_meta.NewMetadataServiceClient(lc),
	}, nil
}

// Close closes the metadata connection.
func (g *GRPCBackend) Close() error { return g.lc.Close() }

func (g *GRPCBackend) ClusterStatus(ctx context.Context) (*pb_meta.ClusterStatusResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := g.admin.ClusterStatus(ctx, &pb_meta.ClusterStatusRequest{})
	return resp, backendErr(err)
}

func (g *GRPCBackend) ListRepairJobs(ctx context.Context, jobStatus string, limit int32) (*pb_meta.ListRepairJobsResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := g.admin.ListRepairJobs(ctx, &pb_meta.ListRepairJobsRequest{Status: jobStatus, Limit: limit})
	return resp, backendErr(err)
}

func (g *GRPCBackend) FileLayout(ctx context.Context, fileID string) (*pb_meta.FileLayoutResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := g.admin.FileLayout(ctx, &pb_meta.FileLayoutRequest{FileId: fileID})
	return resp, backendErr(err)
}

// ListFiles lists files by name prefix. after is the next_page_token of the
// previous page.
func (g *GRPCBackend) ListFiles(ctx context.Context, prefix, after string, limit int32) (*pb_meta.ListFilesResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := g.meta.ListFiles(ctx, &pb_meta.ListFilesRequest{Prefix: prefix, PageToken: after, PageSize: limit})
	return resp, backendErr(err)
}

// DrainNode deregisters a storage node so its chunks are re-replicated.
func (g *GRPCBackend) DrainNode(ctx context.Context, nodeID string) error {
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	_, err := g.meta.DeregisterNode(ctx, &pb_meta.DeregisterNodeRequest{NodeId: nodeID})
	return backendErr(err)
}

// backendErr marks an error without a gRPC status as Unavailable. The
// leader client returns such errors when it has no connection or has
// exhausted its retries against unreachable metadata nodes. Context errors
// pass through unchanged.
func backendErr(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}
