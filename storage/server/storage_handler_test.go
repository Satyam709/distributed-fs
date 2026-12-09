package server

import (
	"context"
	"crypto/sha256"
	"net"
	"os"
	"testing"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	wire "github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/storage/pipeline"
	"github.com/satyam709/distributed-fs/storage/replication"
	"github.com/satyam709/distributed-fs/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1 << 20 // 1 MiB

// ---------------------------------------------------------------------------
// Test infrastructure
// ---------------------------------------------------------------------------

// newTestServer spins up an in-process gRPC server backed by a real DiskStore
// in a temp directory. Returns a connected client and the underlying store.
func newTestServer(t *testing.T) (pb_storage.StorageServiceClient, store.Store) {
	t.Helper()
	return newTestServerWith(t, nil)
}

// newTestServerWith is newTestServer with a metadata client wired into the
// handler.
func newTestServerWith(t *testing.T, meta MetadataClient) (pb_storage.StorageServiceClient, store.Store) {
	t.Helper()

	dir := t.TempDir()

	cs, err := store.NewChecksumIndexBoltDB[[]byte](store.ByteCodec{},
		store.WithDbPath[[]byte](dir),
	)
	require.NoError(t, err)
	require.NoError(t, cs.Open())
	t.Cleanup(cs.CleanUp)

	ds, err := store.NewDiskStore(
		store.WithRootDir(dir),
		store.WithSplitLevel(2),
		store.WithCapacityLimit(64*1024*1024),
		store.WithChecksumStore(cs),
	)
	require.NoError(t, err)

	lis := bufconn.Listen(bufSize)
	srv := grpc.NewServer()
	dialer := replication.NewPeerDialer()
	t.Cleanup(dialer.CloseAll)
	stage := pipeline.NewStage(pipeline.StageConfig{NodeID: "test-node"}, ds, dialer, pipeline.NewRegistry(), nil)
	ss, err := NewStorageServerHandler(ds, nil, meta, "test-node", stage)
	require.NoError(t, err)
	pb_storage.RegisterStorageServiceServer(srv, ss)

	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.GracefulStop)

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return pb_storage.NewStorageServiceClient(conn), ds
}

// testChain is the single-node chain of the test server.
var testChain = []wire.Node{{ID: "test-node"}}

// sendChunk writes payload as chunkId through the test server with
// WriteChunk, expecting sha, and returns the write's result.
func sendChunk(t *testing.T, client pb_storage.StorageServiceClient, chunkId string, payload, sha []byte) wire.Result {
	t.Helper()
	h := wire.Header{ChunkID: chunkId, Generation: 1, Size: int64(len(payload)), SHA256: sha}
	res, err := wire.Send(context.Background(), client, testChain, h, wire.BytesSource(payload), wire.Options{})
	require.NoError(t, err)
	return res
}

// writeChunk writes payload as chunkId with WriteChunk and asserts that the
// node committed it.
func writeChunk(t *testing.T, client pb_storage.StorageServiceClient, chunkId string, payload []byte) {
	t.Helper()
	sum := sha256.Sum256(payload)
	res := sendChunk(t, client, chunkId, payload, sum[:])
	require.NoError(t, res.Err())
}

// chunkId valid for splitLevel=2 (≥4 chars).
const serverTestChunkId = "deadbeef0123456789ab"

// ---------------------------------------------------------------------------
// WriteChunk tests (single-node chain through the handler)
// ---------------------------------------------------------------------------

// TestWriteChunk_HappyPath writes a multi-packet payload and checks that the
// chunk lands in the store and the node confirms it.
func TestWriteChunk_HappyPath(t *testing.T) {
	client, ds := newTestServer(t)

	payload := make([]byte, 3*wire.PacketSize+1024) // 4 packets
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	sum := sha256.Sum256(payload)

	res := sendChunk(t, client, serverTestChunkId, payload, sum[:])
	require.NoError(t, res.Err())
	assert.Equal(t, testChain, res.Confirmed(sum[:]))

	got, readErr := ds.Read(serverTestChunkId)
	require.NoError(t, readErr)
	assert.Equal(t, payload, got)
}

// TestWriteChunk_SinglePacket exercises the single-packet path.
func TestWriteChunk_SinglePacket(t *testing.T) {
	client, ds := newTestServer(t)

	payload := []byte("one-shot chunk payload")
	writeChunk(t, client, serverTestChunkId, payload)

	got, _ := ds.Read(serverTestChunkId)
	assert.Equal(t, payload, got)
}

// TestWriteChunk_EmptyStream checks that a stream closed before its header
// fails with InvalidArgument.
func TestWriteChunk_EmptyStream(t *testing.T) {
	client, _ := newTestServer(t)

	stream, err := client.WriteChunk(context.Background())
	require.NoError(t, err)
	require.NoError(t, stream.CloseSend())

	_, rpcErr := stream.Recv()
	require.Error(t, rpcErr)
	assert.Equal(t, codes.InvalidArgument, status.Code(rpcErr))
}

// TestWriteChunk_IdenticalRetrySucceeds covers a client retrying a write
// whose first attempt already committed: the store must accept it.
func TestWriteChunk_IdenticalRetrySucceeds(t *testing.T) {
	client, ds := newTestServer(t)
	payload := []byte("uploaded twice")

	writeChunk(t, client, serverTestChunkId, payload)
	writeChunk(t, client, serverTestChunkId, payload)

	got, err := ds.Read(serverTestChunkId)
	require.NoError(t, err)
	assert.Equal(t, payload, got)
	size, _ := ds.Size()
	assert.Equal(t, uint64(len(payload)), size)
}

// TestWriteChunk_ConflictingContentRejected rejects different content for
// an existing chunk id without touching the stored chunk.
func TestWriteChunk_ConflictingContentRejected(t *testing.T) {
	client, ds := newTestServer(t)
	original := []byte("original content")
	writeChunk(t, client, serverTestChunkId, original)

	other := []byte("other content")
	sum := sha256.Sum256(other)
	res := sendChunk(t, client, serverTestChunkId, other, sum[:])
	require.Error(t, res.Err())
	require.Len(t, res.Statuses, 1)
	assert.Equal(t, pb_storage.WriteStatus_WRITE_STATUS_CONFLICT, res.Statuses[0].Code)

	got, err := ds.Read(serverTestChunkId)
	require.NoError(t, err)
	assert.Equal(t, original, got)
}

// TestWriteChunk_ChecksumMismatch expects CHECKSUM_MISMATCH, and nothing
// stored, when the data does not match the header's SHA-256.
func TestWriteChunk_ChecksumMismatch(t *testing.T) {
	client, ds := newTestServer(t)

	wrong := sha256.Sum256([]byte("other data"))
	res := sendChunk(t, client, serverTestChunkId, []byte("real data"), wrong[:])
	require.Error(t, res.Err())
	require.Len(t, res.Statuses, 1)
	assert.Equal(t, pb_storage.WriteStatus_WRITE_STATUS_CHECKSUM_MISMATCH, res.Statuses[0].Code)
	assert.False(t, ds.Exists(serverTestChunkId))
}

// TestWriteChunk_FinalAckCarriesChecksum verifies the SHA-256 the node
// reports in its final ack.
func TestWriteChunk_FinalAckCarriesChecksum(t *testing.T) {
	client, _ := newTestServer(t)

	payload := []byte("checksum echo test")
	h := sha256.Sum256(payload)

	res := sendChunk(t, client, serverTestChunkId, payload, h[:])
	require.NoError(t, res.Err())
	require.Len(t, res.Statuses, 1)
	assert.Equal(t, h[:], res.Statuses[0].SHA256)
}

// ---------------------------------------------------------------------------
// GetChunk tests
// ---------------------------------------------------------------------------

// TestGetChunk_HappyPath uploads a chunk then streams it back,
// reassembling the payload and checking byte equality.
func TestGetChunk_HappyPath(t *testing.T) {
	client, _ := newTestServer(t)

	payload := make([]byte, 3*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	writeChunk(t, client, serverTestChunkId, payload)

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	var got []byte
	for {
		frame, recvErr := stream.Recv()
		if recvErr != nil {
			break
		}
		got = append(got, frame.Data...)
		if frame.IsLast {
			_, _ = stream.Recv() // drain EOF
			break
		}
	}
	assert.Equal(t, payload, got)
}

// TestGetChunk_ChunkIdInResponse ensures every frame carries the correct chunk_id.
func TestGetChunk_ChunkIdInResponse(t *testing.T) {
	client, _ := newTestServer(t)

	writeChunk(t, client, serverTestChunkId, []byte("id echo test"))

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	for {
		frame, recvErr := stream.Recv()
		if recvErr != nil {
			break
		}
		assert.Equal(t, serverTestChunkId, frame.ChunkId)
	}
}

// TestGetChunk_ChecksumPerFrame verifies per-frame checksum = SHA-256(frame.Data).
func TestGetChunk_ChecksumPerFrame(t *testing.T) {
	client, _ := newTestServer(t)

	payload := make([]byte, 3*1024)
	for i := range payload {
		payload[i] = byte(i)
	}
	writeChunk(t, client, serverTestChunkId, payload)

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	for {
		frame, recvErr := stream.Recv()
		if recvErr != nil {
			break
		}
		expected := sha256.Sum256(frame.Data)
		assert.Equal(t, expected[:], frame.Checksum,
			"per-frame checksum mismatch for frame len=%d", len(frame.Data))
	}
}

// TestGetChunk_LastFrameMarked verifies exactly one frame has IsLast=true.
func TestGetChunk_LastFrameMarked(t *testing.T) {
	client, _ := newTestServer(t)

	writeChunk(t, client, serverTestChunkId, make([]byte, 3*1024))

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	var lastCount int
	var seenLast bool
	for {
		frame, recvErr := stream.Recv()
		if recvErr != nil {
			break
		}
		if seenLast {
			t.Error("received frame after IsLast=true")
		}
		if frame.IsLast {
			lastCount++
			seenLast = true
		}
	}
	assert.Equal(t, 1, lastCount, "expected exactly one frame with IsLast=true")
}

// TestGetChunk_UnknownChunk expects NotFound when the chunk does not exist.
func TestGetChunk_UnknownChunk(t *testing.T) {
	client, _ := newTestServer(t)

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	_, recvErr := stream.Recv()
	require.Error(t, recvErr)
	assert.Equal(t, codes.NotFound, status.Code(recvErr))
}

// TestGetChunk_EmptyChunkId expects InvalidArgument for an empty chunk_id.
func TestGetChunk_EmptyChunkId(t *testing.T) {
	client, _ := newTestServer(t)

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{
		ChunkId: "",
	})
	require.NoError(t, err)

	_, recvErr := stream.Recv()
	require.Error(t, recvErr)
	assert.Equal(t, codes.InvalidArgument, status.Code(recvErr))
}

// TestGetChunk_MultiFrameReassembly uploads a 200 KiB payload (spans many frames)
// and verifies correct reassembly on the client side.
func TestGetChunk_MultiFrameReassembly(t *testing.T) {
	client, _ := newTestServer(t)

	payload := make([]byte, 200*1024)
	for i := range payload {
		payload[i] = byte(i % 199)
	}
	writeChunk(t, client, serverTestChunkId, payload)

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	var reassembled []byte
	for {
		frame, recvErr := stream.Recv()
		if recvErr != nil {
			break
		}
		reassembled = append(reassembled, frame.Data...)
		if frame.IsLast {
			_, _ = stream.Recv() // drain EOF
			break
		}
	}
	assert.Equal(t, payload, reassembled)
}

// ---------------------------------------------------------------------------
// DeleteChunk tests
// ---------------------------------------------------------------------------

// TestDeleteChunk_HappyPath uploads a chunk then deletes it and verifies
// it is gone from the store.
func TestDeleteChunk_HappyPath(t *testing.T) {
	client, ds := newTestServer(t)

	writeChunk(t, client, serverTestChunkId, []byte("delete me"))
	require.True(t, ds.Exists(serverTestChunkId))

	stream, err := client.DeleteChunk(context.Background(), &pb_storage.DeleteChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	resp, recvErr := stream.Recv()
	require.NoError(t, recvErr)
	assert.True(t, resp.Success)
	assert.Equal(t, int32(200), resp.Response.Code)

	assert.False(t, ds.Exists(serverTestChunkId), "chunk should be absent after delete")
}

// TestDeleteChunk_Idempotent checks that deleting a non-existent chunk
// succeeds (idempotent — not an error if already gone, per spec).
func TestDeleteChunk_Idempotent(t *testing.T) {
	client, _ := newTestServer(t)

	stream, err := client.DeleteChunk(context.Background(), &pb_storage.DeleteChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)

	resp, recvErr := stream.Recv()
	require.NoError(t, recvErr)
	assert.True(t, resp.Success)
}

// TestDeleteChunk_EmptyChunkId expects InvalidArgument for an empty chunk_id.
func TestDeleteChunk_EmptyChunkId(t *testing.T) {
	client, _ := newTestServer(t)

	stream, err := client.DeleteChunk(context.Background(), &pb_storage.DeleteChunkRequest{
		ChunkId: "",
	})
	require.NoError(t, err)

	_, recvErr := stream.Recv()
	require.Error(t, recvErr)
	assert.Equal(t, codes.InvalidArgument, status.Code(recvErr))
}

// ---------------------------------------------------------------------------
// VerifyChunk tests
// ---------------------------------------------------------------------------

// TestVerifyChunk_HappyPath uploads a chunk and verifies it without supplying
// an explicit expected checksum — server checks against its stored checksum.
func TestVerifyChunk_HappyPath(t *testing.T) {
	client, _ := newTestServer(t)

	writeChunk(t, client, serverTestChunkId, []byte("verify me"))

	resp, err := client.VerifyChunk(context.Background(), &pb_storage.VerifyChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.NoError(t, err)
	assert.True(t, resp.IsValid)
}

// TestVerifyChunk_WithCorrectChecksum supplies the correct expected checksum.
func TestVerifyChunk_WithCorrectChecksum(t *testing.T) {
	client, _ := newTestServer(t)

	payload := []byte("verify with correct checksum")
	h := sha256.Sum256(payload)
	writeChunk(t, client, serverTestChunkId, payload)

	resp, err := client.VerifyChunk(context.Background(), &pb_storage.VerifyChunkRequest{
		ChunkId:  serverTestChunkId,
		Checksum: h[:],
	})
	require.NoError(t, err)
	assert.True(t, resp.IsValid)
}

// TestVerifyChunk_WithWrongChecksum supplies an incorrect expected checksum;
// expects IsValid=false (not an RPC error — corruption is a data-level result).
func TestVerifyChunk_WithWrongChecksum(t *testing.T) {
	client, _ := newTestServer(t)

	writeChunk(t, client, serverTestChunkId, []byte("verify with wrong checksum"))

	resp, err := client.VerifyChunk(context.Background(), &pb_storage.VerifyChunkRequest{
		ChunkId:  serverTestChunkId,
		Checksum: make([]byte, 32), // all-zero — will not match
	})
	require.NoError(t, err)
	assert.False(t, resp.IsValid)
}

// TestVerifyChunk_UnknownChunk expects NotFound when the chunk does not exist.
func TestVerifyChunk_UnknownChunk(t *testing.T) {
	client, _ := newTestServer(t)

	_, err := client.VerifyChunk(context.Background(), &pb_storage.VerifyChunkRequest{
		ChunkId: serverTestChunkId,
	})
	require.Error(t, err)
	assert.Equal(t, codes.NotFound, status.Code(err))
}

// TestVerifyChunk_EmptyChunkId expects InvalidArgument for an empty chunk_id.
func TestVerifyChunk_EmptyChunkId(t *testing.T) {
	client, _ := newTestServer(t)

	_, err := client.VerifyChunk(context.Background(), &pb_storage.VerifyChunkRequest{
		ChunkId: "",
	})
	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

// ---------------------------------------------------------------------------
// Constructor tests
// ---------------------------------------------------------------------------

// TestNewStorageServer_NilStore verifies that passing a nil store returns an error.
func TestNewStorageServer_NilStore(t *testing.T) {
	_, err := NewStorageServerHandler(nil, nil, nil, "test-node", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Store must not be nil")
}

// TestWriteChunk_DelegatesToStage verifies that WriteChunk is served by the
// pipeline stage.
func TestWriteChunk_DelegatesToStage(t *testing.T) {
	client, ds := newTestServer(t)
	data := []byte("pipelined chunk data")
	sum := sha256.Sum256(data)
	h := wire.Header{ChunkID: "chunk-wc", Generation: 1, Size: int64(len(data)), SHA256: sum[:]}

	res, err := wire.Send(context.Background(), client, []wire.Node{{ID: "test-node"}}, h, wire.BytesSource(data), wire.Options{})
	require.NoError(t, err)
	require.NoError(t, res.Err())
	got, err := ds.Verify("chunk-wc")
	require.NoError(t, err)
	assert.Equal(t, sum[:], got)
}

// TestNewStorageServer_NilStage verifies that the pipeline stage is required.
func TestNewStorageServer_NilStage(t *testing.T) {
	_, ds := newTestServer(t)
	_, err := NewStorageServerHandler(ds, nil, nil, "test-node", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Stage must not be nil")
}

// ---------------------------------------------------------------------------
// Metadata client fake
// ---------------------------------------------------------------------------

// fakeMeta records the ReportCorruption requests it receives.
type fakeMeta struct {
	corruptions chan corruptionReport
}

// corruptionReport is one ReportCorruption call and the state of its context
// at call time.
type corruptionReport struct {
	req         *pb_meta.ReportCorruptionRequest
	ctxErr      error
	hasDeadline bool
}

func newFakeMeta() *fakeMeta {
	return &fakeMeta{corruptions: make(chan corruptionReport, 8)}
}

func (f *fakeMeta) ReportCorruption(ctx context.Context, in *pb_meta.ReportCorruptionRequest, _ ...grpc.CallOption) (*pb_meta.ReportCorruptionResponse, error) {
	_, hasDeadline := ctx.Deadline()
	f.corruptions <- corruptionReport{req: in, ctxErr: ctx.Err(), hasDeadline: hasDeadline}
	return &pb_meta.ReportCorruptionResponse{Success: true}, nil
}

// ---------------------------------------------------------------------------
// Corruption handling
// ---------------------------------------------------------------------------

// TestGetChunk_CorruptBlockQuarantinesAndReports flips one byte of a stored
// chunk: the read fails with DataLoss, the replica is quarantined, and the
// corruption is reported to metadata.
func TestGetChunk_CorruptBlockQuarantinesAndReports(t *testing.T) {
	meta := newFakeMeta()
	client, s := newTestServerWith(t, meta)

	payload := make([]byte, 150*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	writeChunk(t, client, serverTestChunkId, payload)

	path, err := s.PathForChunk(serverTestChunkId)
	require.NoError(t, err)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	raw[70*1024] ^= 0xFF
	require.NoError(t, os.WriteFile(path, raw, 0o644))

	stream, err := client.GetChunk(context.Background(), &pb_storage.GetChunkRequest{ChunkId: serverTestChunkId})
	require.NoError(t, err)
	var recvErr error
	for recvErr == nil {
		_, recvErr = stream.Recv()
	}
	assert.Equal(t, codes.DataLoss, status.Code(recvErr))

	assert.False(t, s.Exists(serverTestChunkId), "the corrupt replica must be quarantined")

	select {
	case got := <-meta.corruptions:
		assert.Equal(t, serverTestChunkId, got.req.ChunkId)
		assert.Equal(t, "test-node", got.req.ReporterId)
		assert.NoError(t, got.ctxErr, "the report must not inherit the finished RPC's context")
		assert.True(t, got.hasDeadline, "the report must be bounded by a timeout")
	case <-time.After(2 * time.Second):
		t.Fatal("ReportCorruption was not called within 2s")
	}
}
