package service

import (
	"context"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type registerRecorder struct {
	mockMetadataClient
	got *pb_meta.RegisterNodeRequest
}

func (r *registerRecorder) RegisterNode(_ context.Context, in *pb_meta.RegisterNodeRequest, _ ...grpc.CallOption) (*pb_meta.RegisterNodeResponse, error) {
	r.got = in
	return &pb_meta.RegisterNodeResponse{NodeId: in.NodeId}, nil
}

func TestRegister_SendsFullReportWithReportTime(t *testing.T) {
	client := &registerRecorder{}
	ni := &mockNodeInfo{nodeID: "n1", chunks: []string{"a", "b"}}
	before := time.Now().UnixMilli()

	require.NoError(t, NewStorageNodeRegisterer(ni, client).RegisterWithMetadata(context.Background()))

	require.NotNil(t, client.got)
	assert.Equal(t, []string{"a", "b"}, client.got.ChunkIds)
	assert.GreaterOrEqual(t, client.got.ReportTimeUnixMs, before)
	assert.LessOrEqual(t, client.got.ReportTimeUnixMs, time.Now().UnixMilli())
}
