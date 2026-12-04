package dfsclient

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/satyam709/distributed-fs/client/internal/dfsclientconfig"
	"github.com/satyam709/distributed-fs/client/internal/manifest"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/service"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
	"github.com/satyam709/distributed-fs/internal/pipeline"
)

// Client is the main entrypoint for the DFS SDK.
// It manages gRPC connections, chunking, manifests, and provides a
// clean API for file operations on the distributed file system.
//
// A Client is safe for concurrent use by multiple goroutines.
type Client struct {
	cfg       *dfsclientconfig.Config
	metadata  metadataclient.Client
	storage   storageclient.Client
	manifests *manifest.Manager
}

// New creates a new DFS client with the given options.
// The returned Client must be closed with Close() when no longer needed.
//
//	c, err := dfsclient.New(
//	    dfsclient.WithMetadataAddrs("meta-1:50050", "meta-2:50050"),
//	    dfsclient.WithChunkSize(8 * 1024 * 1024),
//	)
func New(opts ...Option) (*Client, error) {
	cfg := dfsclientconfig.DefaultConfig()
	for _, opt := range opts {
		opt(cfg)
	}

	if len(cfg.MetadataAddrs) == 0 {
		return nil, fmt.Errorf("dfsclient: at least one metadata address is required")
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("dfsclient: %w", err)
	}

	meta, err := metadataclient.NewGRPCClient(cfg.MetadataAddrs, cfg.RetryPolicy(), cfg.RPCTimeout)
	if err != nil {
		return nil, fmt.Errorf("dfsclient: failed to connect to metadata service: %w", err)
	}

	storage := storageclient.NewGRPCClient(pipeline.Options{Window: cfg.PipelineWindow, AckTimeout: cfg.PipelineAckTimeout})
	mgr := manifest.NewManager(cfg.ManifestDir)

	return &Client{
		cfg:       cfg,
		metadata:  meta,
		storage:   storage,
		manifests: mgr,
	}, nil
}

// newFromDeps creates a Client with injected dependencies (for testing).
func newFromDeps(cfg *dfsclientconfig.Config, meta metadataclient.Client, storage storageclient.Client, mgr *manifest.Manager) *Client {
	return &Client{
		cfg:       cfg,
		metadata:  meta,
		storage:   storage,
		manifests: mgr,
	}
}

// Upload uploads a local file at filePath to the distributed FS under remoteName.
// If progress is non-nil, it is called after each chunk completes or fails.
// An interrupted upload keeps its manifest and can be finished with
// ResumeUpload.
//
//	result, err := c.Upload(ctx, "./data.bin", "data.bin", func(info dfsclient.ProgressInfo) {
//	    fmt.Printf("%.1f%% complete\n", info.Percent())
//	})
func (c *Client) Upload(ctx context.Context, filePath, remoteName string, progress ProgressFunc) (*UploadResult, error) {
	svc := service.NewUploadService(c.cfg, c.metadata, c.storage, c.manifests)
	return runUpload(ctx, svc.Upload, filePath, remoteName, progress)
}

// ResumeUpload finishes an interrupted upload of filePath as remoteName,
// writing only the chunks not yet committed. Chunks already committed are
// reported to progress as done first. It returns ErrNoManifest when there
// is no such upload, ErrSourceChanged when the file changed since, and
// ErrUploadExpired when the cluster no longer knows the upload.
//
//	result, err := c.ResumeUpload(ctx, "./data.bin", "data.bin", nil)
func (c *Client) ResumeUpload(ctx context.Context, filePath, remoteName string, progress ProgressFunc) (*UploadResult, error) {
	svc := service.NewUploadService(c.cfg, c.metadata, c.storage, c.manifests)
	return runUpload(ctx, svc.Resume, filePath, remoteName, progress)
}

// uploadFunc is service.UploadService.Upload or Resume.
type uploadFunc func(ctx context.Context, filePath, fileName string, progress service.ProgressCallback) (*service.UploadResult, error)

// runUpload runs upload with progress adapted to the SDK callback and
// converts its result, partial when it failed.
func runUpload(ctx context.Context, upload uploadFunc, filePath, remoteName string, progress ProgressFunc) (*UploadResult, error) {
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("dfsclient: failed to stat file: %w", err)
	}

	result, err := upload(ctx, filePath, remoteName, adaptProgress(progress, fileInfo.Size()))
	if result == nil {
		return nil, err
	}
	return &UploadResult{
		FileID:       result.FileID,
		FileName:     result.FileName,
		TotalSize:    result.TotalSize,
		ChunksTotal:  result.ChunksTotal,
		ChunksDone:   result.ChunksDone,
		ChunksFailed: result.ChunksFailed,
	}, err
}

// adaptProgress adapts progress to the service callback. BytesDone is the
// sum of the bytes the service reported, and calls are serialised, so
// progress sees BytesDone only grow. It returns nil for a nil progress.
func adaptProgress(progress ProgressFunc, totalBytes int64) service.ProgressCallback {
	if progress == nil {
		return nil
	}
	var mu sync.Mutex
	var bytesDone int64
	return func(chunkIndex, total int, bytes int64, chunkErr error) {
		mu.Lock()
		defer mu.Unlock()
		bytesDone += bytes
		progress(ProgressInfo{
			ChunkIndex:  chunkIndex,
			ChunksTotal: total,
			BytesDone:   bytesDone,
			BytesTotal:  totalBytes,
			Err:         chunkErr,
		})
	}
}

// UploadReader uploads data from an io.Reader to the distributed FS.
// This is useful for HTTP request bodies, in-memory buffers, and other
// streaming sources where no local file exists.
//
// The data is first written to a temporary file (since chunking requires
// random access), then uploaded normally, and the temp file is cleaned up.
// A failed UploadReader cannot be resumed and leaves no manifest behind.
//
//	result, err := c.UploadReader(ctx, req.Body, req.ContentLength, "upload.bin", nil)
func (c *Client) UploadReader(ctx context.Context, r io.Reader, size int64, remoteName string, progress ProgressFunc) (*UploadResult, error) {
	// Write to a temp file — chunking requires random access via ReadAt.
	tmpDir := filepath.Join(c.cfg.ManifestDir, ".tmp")
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, fmt.Errorf("dfsclient: failed to create temp dir: %w", err)
	}

	tmpFile, err := os.CreateTemp(tmpDir, "dfs-upload-*")
	if err != nil {
		return nil, fmt.Errorf("dfsclient: failed to create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	if _, err := io.Copy(tmpFile, r); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("dfsclient: failed to buffer upload data: %w", err)
	}
	_ = tmpFile.Close()

	// The temp file goes away on return, so a failed upload could never be
	// resumed: UploadTransient deletes its manifest.
	svc := service.NewUploadService(c.cfg, c.metadata, c.storage, c.manifests)
	return runUpload(ctx, svc.UploadTransient, tmpPath, remoteName, progress)
}

// Download downloads a file from the distributed FS to the local outputPath.
// An empty outputPath means the configured output dir, and an outputPath
// that is an existing directory means that directory; either way the file
// takes the base name of remoteName. The file appears at outputPath only
// once it is complete, and a failed download leaves any file already there
// untouched. If progress is non-nil, it is called after each chunk
// completes or fails.
//
//	result, err := c.Download(ctx, "data.bin", "./downloads/data.bin", nil)
func (c *Client) Download(ctx context.Context, remoteName, outputPath string, progress ProgressFunc) (*DownloadResult, error) {
	svc := service.NewDownloadService(c.cfg, c.metadata, c.storage)
	outputPath = service.ResolveOutputPath(c.cfg.OutputDir, remoteName, outputPath)

	// The total is unknown until metadata returns it.
	internalProgress := adaptProgress(progress, 0)

	result, err := svc.Download(ctx, remoteName, outputPath, internalProgress)
	if err != nil {
		if result != nil {
			return &DownloadResult{
				FileID:     result.FileID,
				FileName:   result.FileName,
				TotalSize:  result.TotalSize,
				OutputPath: result.OutputPath,
			}, err
		}
		return nil, err
	}

	return &DownloadResult{
		FileID:     result.FileID,
		FileName:   result.FileName,
		TotalSize:  result.TotalSize,
		OutputPath: result.OutputPath,
	}, nil
}

// List returns files stored in the distributed FS.
// If prefix is non-empty, only files whose names start with prefix are returned.
//
//	files, err := c.List(ctx, "reports/")
func (c *Client) List(ctx context.Context, prefix string) ([]FileInfo, error) {
	svc := service.NewListService(c.metadata)

	internalFiles, err := svc.ListFiles(ctx, prefix)
	if err != nil {
		return nil, fmt.Errorf("dfsclient: %w", err)
	}

	files := make([]FileInfo, len(internalFiles))
	for i, f := range internalFiles {
		files[i] = FileInfo{
			FileID:     f.FileID,
			FileName:   f.FileName,
			FileSize:   f.FileSize,
			ChunkSize:  f.ChunkSize,
			ChunkCount: len(f.ChunkIDs),
			Status:     f.Status,
			CreatedAt:  f.CreatedAt,
		}
	}
	return files, nil
}

// Delete deletes a file from the distributed FS by its file ID.
//
//	err := c.Delete(ctx, "file-001")
func (c *Client) Delete(ctx context.Context, fileID string) error {
	svc := service.NewListService(c.metadata)

	if err := svc.DeleteFile(ctx, fileID); err != nil {
		return fmt.Errorf("dfsclient: %w", err)
	}
	return nil
}

// Close cleans up all connections and resources held by the client.
// Must be called when the client is no longer needed.
func (c *Client) Close() error {
	var firstErr error

	if err := c.metadata.Close(); err != nil {
		firstErr = fmt.Errorf("dfsclient: failed to close metadata connection: %w", err)
	}
	if err := c.storage.Close(); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("dfsclient: failed to close storage connections: %w", err)
	}

	return firstErr
}
