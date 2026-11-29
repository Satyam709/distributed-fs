package metadataclient

import (
	"context"
	"slices"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"google.golang.org/grpc"
)

// fakeListStub serves ListFiles from a fixed sequence of pages and records
// the page tokens it was asked for. Other RPCs are not implemented.
type fakeListStub struct {
	pb_meta.MetadataServiceClient
	pages  []*pb_meta.ListFilesResponse
	tokens []string
}

func (f *fakeListStub) ListFiles(_ context.Context, in *pb_meta.ListFilesRequest, _ ...grpc.CallOption) (*pb_meta.ListFilesResponse, error) {
	f.tokens = append(f.tokens, in.GetPageToken())
	page := f.pages[min(len(f.tokens)-1, len(f.pages)-1)]
	return page, nil
}

func page(token string, names ...string) *pb_meta.ListFilesResponse {
	resp := &pb_meta.ListFilesResponse{NextPageToken: token}
	for _, n := range names {
		resp.Files = append(resp.Files, &pb_meta.FileInfo{FileName: n})
	}
	return resp
}

func newTestGRPCClient(stub pb_meta.MetadataServiceClient) *GRPCClient {
	return &GRPCClient{metaClient: stub, rpcTimeout: time.Second}
}

func TestListFiles_FollowsPageTokens(t *testing.T) {
	stub := &fakeListStub{pages: []*pb_meta.ListFilesResponse{
		page("a2", "a1", "a2"),
		page("", "b1"),
	}}

	files, err := newTestGRPCClient(stub).ListFiles(context.Background(), "")
	if err != nil {
		t.Fatalf("ListFiles: %v", err)
	}
	if len(files) != 3 || files[0].FileName != "a1" || files[2].FileName != "b1" {
		t.Fatalf("unexpected files: %+v", files)
	}
	if want := []string{"", "a2"}; !slices.Equal(stub.tokens, want) {
		t.Fatalf("requested tokens %q, want %q", stub.tokens, want)
	}
}

func TestListFiles_RepeatedPageTokenIsAnError(t *testing.T) {
	// The server keeps answering with the same cursor; the client must not
	// loop forever.
	stub := &fakeListStub{pages: []*pb_meta.ListFilesResponse{page("same", "x")}}

	if _, err := newTestGRPCClient(stub).ListFiles(context.Background(), ""); err == nil {
		t.Fatal("expected an error for a repeated page token")
	}
	if len(stub.tokens) != 2 {
		t.Fatalf("expected 2 requests before giving up, got %d", len(stub.tokens))
	}
}
