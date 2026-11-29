package server

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (h *MetadataServiceHandler) CreateFile(ctx context.Context, req *pb.CreateFileRequest) (*pb.CreateFileResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}
	// TODO: Make the flow simpler - client will have no responsiblity of file id, server will generate it
	if req.FileId == "" {
		req.FileId = uuid.New().String()
	}
	// check duplicate filename
	_, err := h.deps.FSM.GetFile(req.FileId)
	if err == nil {
		return nil, status.Errorf(codes.AlreadyExists, "file with ID '%s' already exists", req.FileId)
	}

	// Validate chunk_size: must be within [64KB, 64MB]
	const (
		minChunkSize = 64 * 1024        // 64 KB
		maxChunkSize = 64 * 1024 * 1024 // 64 MB
	)
	if req.ChunkSize <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "chunk_size must be positive, got %d", req.ChunkSize)
	}
	if req.ChunkSize < minChunkSize {
		return nil, status.Errorf(codes.InvalidArgument, "chunk_size %d is below minimum %d (64 KB)", req.ChunkSize, minChunkSize)
	}
	if req.ChunkSize > maxChunkSize {
		return nil, status.Errorf(codes.InvalidArgument, "chunk_size %d exceeds maximum %d (64 MB)", req.ChunkSize, maxChunkSize)
	}

	// The chunk list must match the declared size: ceil(size/chunk_size)
	// chunks, and exactly one chunk for an empty file. The FSM enforces the
	// same rule; checking here gives the client a precise error and avoids
	// wasted placement work.
	if req.FileSize < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "file_size must not be negative, got %d", req.FileSize)
	}
	wantChunks := (req.FileSize + req.ChunkSize - 1) / req.ChunkSize
	if wantChunks == 0 {
		wantChunks = 1
	}
	if int64(len(req.ChunkIds)) != wantChunks {
		return nil, status.Errorf(codes.InvalidArgument,
			"file_size %d with chunk_size %d needs %d chunk ids, got %d",
			req.FileSize, req.ChunkSize, wantChunks, len(req.ChunkIds))
	}

	// get the placements for chunks of file
	var aliveNodes []fsm.NodeEntry
	if aliveNodes, err = h.deps.FSM.GetLiveNodes(); err != nil {
		return nil, status.Errorf(codes.Internal, "error getting live nodes: %v", err)
	}
	var chPlacements []*pb.ChunkPlacement
	rf := h.deps.ReplicationFactor
	for _, v := range req.ChunkIds {
		outNodes, err := h.deps.TargetPlacement.SelectNodes(aliveNodes, v, int(req.ChunkSize), rf)
		if err != nil || len(outNodes) == 0 {
			return nil, status.Errorf(codes.Internal, "error getting placement for chunk %s: %v", v, err)
		}

		transform := func(nodes ...fsm.NodeEntry) []*pb.NodeInfo {
			out := []*pb.NodeInfo{}
			for _, v := range nodes {
				out = append(out, &pb.NodeInfo{
					NodeId:    v.NodeID,
					Address:   v.Address,
					FreeSpace: int64(v.FreeSpace),
				})
			}
			return out
		}

		out := transform(outNodes...)

		chPlacements = append(chPlacements, &pb.ChunkPlacement{
			ChunkId:  v,
			Primary:  out[0],
			Replicas: out[1:],
		})
	}

	// chunks placement done -> create file
	cmd, err := newCommand(fsm.CmdCreateFile, fsm.CommandCreateFile{
		FileID:    req.FileId,
		FileName:  req.FileName,
		FileSize:  uint64(req.FileSize),
		ChunkSize: uint64(req.ChunkSize),
		ChunkIDs:  req.ChunkIds,
		CreatedAt: time.Now(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error creating command: %v", err)
	}

	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		if errors.Is(err, fsm.ErrNameExists) {
			return nil, status.Errorf(codes.AlreadyExists, "file name already exists: %q", req.FileName)
		}
		return nil, status.Errorf(codes.Internal, "error proposing command: %v", err)
	}

	// TODO: should there be a dedicated handler to give the placement options for a chunk
	// currently chunk replica in fsm is populated by storage nodes at CommitChunk
	return &pb.CreateFileResponse{FileId: req.FileId, Placements: chPlacements}, nil
}

func (h *MetadataServiceHandler) GetFile(ctx context.Context, req *pb.GetFileRequest) (*pb.GetFileResponse, error) {
	if err := h.verifyLeader(ctx); err != nil {
		return nil, err
	}

	file, err := h.deps.FSM.GetFile(req.FileId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "file not found: %s", req.FileId)
	}
	return h.fileResponse(file)
}

// StatFile looks a file up by its name and returns the same payload as
// GetFile: the file record plus its chunks with live replica addresses.
func (h *MetadataServiceHandler) StatFile(ctx context.Context, req *pb.StatFileRequest) (*pb.GetFileResponse, error) {
	if err := h.verifyLeader(ctx); err != nil {
		return nil, err
	}

	file, err := h.deps.FSM.GetFileByName(req.FileName)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "file not found: %q", req.FileName)
	}
	return h.fileResponse(file)
}

// fileResponse builds the GetFileResponse for a complete file.
func (h *MetadataServiceHandler) fileResponse(file *fsm.FileRecord) (*pb.GetFileResponse, error) {
	if file.Status != fsm.FileStatusComplete {
		return nil, status.Errorf(codes.NotFound, "file %s is not available (status: %s)", file.FileID, file.Status)
	}
	// get all chunks for this file in order
	chunks, err := h.deps.FSM.GetFileChunks(file.FileID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error fetching file chunks: %v", err)
	}

	// for each chunk, get its live nodes location
	pbChunks := make([]*pb.ChunkInfo, 0, len(chunks))

	for _, ck := range chunks {
		resolvedAddrs := make([]string, 0, len(ck.Replicas))
		for _, rep := range ck.Replicas {
			node, err := h.deps.FSM.GetNode(rep)
			if err != nil {
				continue
			}
			if node.Status == fsm.NodeStatusDead || node.Status == fsm.NodeStatusDraining {
				continue
			}
			if node.Address != "" {
				resolvedAddrs = append(resolvedAddrs, node.Address)
			}
		}

		pbChunks = append(pbChunks, &pb.ChunkInfo{
			ChunkId:    ck.ChunkID,
			FileId:     ck.FileID,
			ChunkIndex: int32(ck.ChunkIndex),
			Size:       ck.Size,
			Checksum:   ck.Checksum,
			Replicas:   resolvedAddrs,
			Status:     string(ck.Status),
		})
	}

	return &pb.GetFileResponse{
		File:   fileInfo(file),
		Chunks: pbChunks,
	}, nil
}

func fileInfo(f *fsm.FileRecord) *pb.FileInfo {
	return &pb.FileInfo{
		FileId:    f.FileID,
		FileName:  f.Filename,
		FileSize:  int64(f.FileSize),
		ChunkSize: int64(f.ChunkSize),
		ChunkIds:  f.ChunkIDs,
		Status:    string(f.Status),
		CreatedAt: f.CreatedAt.Unix(),
		UpdatedAt: f.UpdatedAt.Unix(),
	}
}

func (h *MetadataServiceHandler) DeleteFile(ctx context.Context, req *pb.DeleteFileRequest) (*pb.DeleteFileResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}
	// verofy file exosts before proposing - fall fast with clear error
	_, err := h.deps.FSM.GetFile(req.FileId)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "file not found: %s", req.FileId)
	}

	// propose cmdDeleteFile through raft
	cmd, err := newCommand(fsm.CmdDeleteFile, fsm.CommandDeleteFile{
		FileID:    req.FileId,
		UpdatedAt: time.Now(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error creating delete command: %v", err)
	}

	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		return nil, status.Errorf(codes.Internal, "error proposing delete command: %v", err)
	}
	return &pb.DeleteFileResponse{Success: true}, nil
}

func (h *MetadataServiceHandler) ListFiles(ctx context.Context, req *pb.ListFilesRequest) (*pb.ListFilesResponse, error) {
	if err := h.verifyLeader(ctx); err != nil {
		return nil, err
	}

	limit := int(req.PageSize)
	if limit <= 0 {
		limit = defaultPageSize
	}
	if limit > maxPageSize {
		limit = maxPageSize
	}

	// The page token is the last file name of the previous page.
	files, next := h.deps.FSM.ListFilesPage(req.Prefix, req.PageToken, limit, fsm.FileStatusComplete)

	pbFiles := make([]*pb.FileInfo, 0, len(files))
	for _, f := range files {
		pbFiles = append(pbFiles, fileInfo(f))
	}
	return &pb.ListFilesResponse{Files: pbFiles, NextPageToken: next}, nil
}

func (h *MetadataServiceHandler) CommitFile(ctx context.Context, req *pb.CommitFileRequest) (*pb.CommitFileResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}
	cmd, err := newCommand(fsm.CmdCommitFile, fsm.CommandCommitFile{
		FileID:    req.FileId,
		FileSize:  uint64(req.FileSize),
		Checksum:  req.Checksum,
		UpdatedAt: time.Now(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "error creating commit command: %v", err)
	}
	if err := fsm.Propose(h.deps.Raft, cmd); err != nil {
		return nil, status.Errorf(codes.Internal, "error proposing commit command: %v", err)
	}
	return &pb.CommitFileResponse{Success: true}, nil

}
