package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/satyam709/distributed-fs/client/internal/chunker"
	"github.com/satyam709/distributed-fs/client/internal/dfsclientconfig"
	"github.com/satyam709/distributed-fs/client/internal/manifest"
	"github.com/satyam709/distributed-fs/client/internal/metadataclient"
	"github.com/satyam709/distributed-fs/client/internal/storageclient"
	"github.com/satyam709/distributed-fs/internal/chunking"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrSourceChanged means the local file changed (size or modification
// time) since the interrupted upload, so resuming would commit a mix of old
// and new chunks.
var ErrSourceChanged = errors.New("upload: the source file changed since the interrupted upload")

// ErrNameTaken means CreateFile answered AlreadyExists and metadata has no
// upload of this file's ID: another file owns the name.
var ErrNameTaken = errors.New("upload: the file name is taken")

// fileStatusComplete is the status of a committed file.
const fileStatusComplete = "complete"

type UploadResult struct {
	FileID       string
	FileName     string
	TotalSize    int64
	ChunksTotal  int
	ChunksDone   int
	ChunksFailed int
	Error        error
}

// ProgressCallback is called once per chunk when it completes or fails.
// bytes is the chunk's size when it completed and 0 when it failed, so the
// bytes reported add up to the bytes transferred.
type ProgressCallback func(chunkIndex int, total int, bytes int64, err error)

type UploadService struct {
	cfg       *dfsclientconfig.Config
	metadata  metadataclient.Client
	storage   storageclient.Client
	manifests *manifest.Manager
}

func NewUploadService(
	cfg *dfsclientconfig.Config,
	meta metadataclient.Client,
	storage storageclient.Client,
	manifests *manifest.Manager,
) *UploadService {
	return &UploadService{
		cfg:       cfg,
		metadata:  meta,
		storage:   storage,
		manifests: manifests,
	}
}

// Upload uploads the file at filePath as fileName. Its manifest is written
// before CreateFile and kept on failure, so Resume can finish the upload,
// unless the upload can never resume: ErrUploadExpired, or ErrNameTaken
// when another file owns fileName.
func (s *UploadService) Upload(ctx context.Context, filePath string, fileName string, progress ProgressCallback) (*UploadResult, error) {
	return s.upload(ctx, filePath, fileName, progress, false)
}

// UploadTransient is Upload for a source file that does not outlive the
// call, such as the temp file of an io.Reader upload: the upload could
// never be resumed, so its manifest is deleted on any failure.
func (s *UploadService) UploadTransient(ctx context.Context, filePath string, fileName string, progress ProgressCallback) (*UploadResult, error) {
	return s.upload(ctx, filePath, fileName, progress, true)
}

// upload runs Upload; transient deletes the manifest on any failure.
func (s *UploadService) upload(ctx context.Context, filePath string, fileName string, progress ProgressCallback, transient bool) (_ *UploadResult, err error) {
	sourcePath, err := filepath.Abs(filePath)
	if err != nil {
		return nil, fmt.Errorf("upload: failed to resolve %s: %w", filePath, err)
	}
	fileInfo, err := os.Stat(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("upload: failed to stat file: %w", err)
	}

	// An empty file has one descriptor of size 0, uploaded as an empty chunk.
	descriptors, err := chunker.GenerateDescriptors(sourcePath, s.cfg.ChunkSize)
	if err != nil {
		return nil, fmt.Errorf("upload: failed to chunk file: %w", err)
	}

	m := &manifest.UploadManifest{
		Version:       manifest.Version,
		FileID:        descriptors[0].FileID,
		Filename:      fileName,
		SourcePath:    sourcePath,
		SourceSize:    fileInfo.Size(),
		SourceModTime: fileInfo.ModTime(),
		ChunkSize:     s.cfg.ChunkSize,
		ChunkIDs:      make([]string, len(descriptors)),
		ChunkStatus:   make(map[string]bool, len(descriptors)),
	}
	for i, d := range descriptors {
		m.ChunkIDs[i] = d.ChunkID
		m.ChunkStatus[d.ChunkID] = false
	}
	if err := s.manifests.Create(m); err != nil {
		return nil, fmt.Errorf("upload: failed to create manifest: %w", err)
	}
	if transient {
		defer func() {
			if err != nil {
				s.deleteManifest(m.FileID)
			}
		}()
	} else {
		defer s.dropManifestIfExpired(m.FileID, &err)
	}

	created, err := s.metadata.CreateFile(ctx, m.FileID, fileName, m.SourceSize, m.ChunkSize, m.ChunkIDs)
	switch status.Code(err) {
	case codes.OK:
		if created.MinWriteReplicas < 1 {
			return nil, fmt.Errorf("upload: CreateFile returned write quorum %d, want >= 1", created.MinWriteReplicas)
		}
		m.Created = true
		m.MinWriteReplicas = created.MinWriteReplicas
		m.ReplicationFactor = created.ReplicationFactor
		m.Pipelines = make(map[string][]metadataclient.Node, len(created.Placements))
		for _, p := range created.Placements {
			m.Pipelines[p.ChunkID] = p.Pipeline
		}
		if err := s.manifests.Update(m); err != nil {
			return nil, fmt.Errorf("upload: failed to update manifest: %w", err)
		}
	case codes.AlreadyExists:
		// FileID is a fresh UUID, so either an earlier try of this very
		// CreateFile was applied and its response lost (the leader client
		// retries Unavailable and DeadlineExceeded), or another file owns
		// the name. learnQuorum tells them apart: its ReplacePipelineNode
		// succeeds only for a chunk of FileID while FileID is being
		// uploaded, and it learns the quorum the lost response carried.
		m.Created = true
		if err := s.manifests.Update(m); err != nil {
			return nil, fmt.Errorf("upload: failed to update manifest: %w", err)
		}
		if qErr := s.learnQuorum(ctx, m); qErr != nil {
			if errors.Is(qErr, ErrUploadExpired) {
				return nil, fmt.Errorf("%w: %q (CreateFile: %w; %v)", ErrNameTaken, fileName, err, qErr)
			}
			return nil, qErr
		}
	default:
		return nil, fmt.Errorf("upload: CreateFile failed: %w", err)
	}

	return s.uploadPending(ctx, m, descriptors, progress)
}

// Resume finishes the interrupted upload of filePath as fileName from its
// manifest, writing only the chunks not yet committed. It returns
// manifest.ErrNoManifest when there is no such upload and ErrSourceChanged,
// before any RPC, when the file changed since. An expired upload deletes
// the manifest and returns ErrUploadExpired; any other failure keeps it.
func (s *UploadService) Resume(ctx context.Context, filePath, fileName string, progress ProgressCallback) (_ *UploadResult, err error) {
	sourcePath, err := filepath.Abs(filePath)
	if err != nil {
		return nil, fmt.Errorf("upload: failed to resolve %s: %w", filePath, err)
	}
	m, err := s.manifests.FindResumable(sourcePath, fileName)
	if err != nil {
		return nil, fmt.Errorf("upload: %w", err)
	}
	fileInfo, err := os.Stat(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("upload: failed to stat file: %w", err)
	}
	if fileInfo.Size() != m.SourceSize || !fileInfo.ModTime().Equal(m.SourceModTime) {
		return nil, fmt.Errorf("%w: %s was %d bytes modified %s, is %d bytes modified %s",
			ErrSourceChanged, sourcePath, m.SourceSize, m.SourceModTime, fileInfo.Size(), fileInfo.ModTime())
	}
	descriptors, err := manifestDescriptors(m)
	if err != nil {
		return nil, err
	}
	defer s.dropManifestIfExpired(m.FileID, &err)

	// The interrupted run may have committed the file and died before
	// deleting the manifest.
	committed, err := s.isCommitted(ctx, m)
	if err != nil {
		return nil, err
	}
	if committed {
		if progress != nil {
			for _, d := range descriptors {
				progress(d.ChunkIndex, len(descriptors), d.Size, nil)
			}
		}
		if err := s.manifests.Delete(m.FileID); err != nil {
			log.Printf("upload: failed to delete manifest: %v", err)
		}
		return &UploadResult{
			FileID: m.FileID, FileName: m.Filename, TotalSize: m.SourceSize,
			ChunksTotal: len(descriptors), ChunksDone: len(descriptors),
		}, nil
	}

	if !m.Created {
		created, err := s.metadata.CreateFile(ctx, m.FileID, m.Filename, m.SourceSize, m.ChunkSize, m.ChunkIDs)
		switch status.Code(err) {
		case codes.OK:
			m.MinWriteReplicas = created.MinWriteReplicas
			m.ReplicationFactor = created.ReplicationFactor
			m.Pipelines = make(map[string][]metadataclient.Node, len(created.Placements))
			for _, p := range created.Placements {
				m.Pipelines[p.ChunkID] = p.Pipeline
			}
		case codes.AlreadyExists:
			// The interrupted CreateFile was applied but its response
			// lost: pipelines and quorum are unknown.
		default:
			return nil, fmt.Errorf("upload: CreateFile failed: %w", err)
		}
		m.Created = true
		if err := s.manifests.Update(m); err != nil {
			return nil, fmt.Errorf("upload: failed to update manifest: %w", err)
		}
	}

	if m.MinWriteReplicas < 1 || m.ReplicationFactor < 1 {
		if err := s.learnQuorum(ctx, m); err != nil {
			return nil, err
		}
	}

	return s.uploadPending(ctx, m, descriptors, progress)
}

// isCommitted reports whether metadata holds m's file as complete.
func (s *UploadService) isCommitted(ctx context.Context, m *manifest.UploadManifest) (bool, error) {
	fi, _, err := s.metadata.GetFileByName(ctx, m.Filename)
	switch status.Code(err) {
	case codes.OK:
		return fi != nil && fi.FileID == m.FileID && fi.Status == fileStatusComplete, nil
	case codes.NotFound:
		return false, nil
	default:
		return false, fmt.Errorf("upload: StatFile failed: %w", err)
	}
}

// learnQuorum learns the write quorum and replication factor, unknown
// after CreateFile answered AlreadyExists, from a ReplacePipelineNode call
// for RF nodes (count 0) for the first pending chunk, which also gives that
// chunk its pipeline. Both are persisted, so later resumes have them. It
// runs before the chunks are written in parallel, so writeChunk always gets
// a plan with a known quorum and the manifest is never rewritten from two
// places at once.
func (s *UploadService) learnQuorum(ctx context.Context, m *manifest.UploadManifest) error {
	i := firstPending(m)
	if i < 0 {
		return nil // every chunk is committed: only CommitFile is left
	}
	chunkID := m.ChunkIDs[i]
	nodes, minWrite, rf, err := s.metadata.ReplacePipelineNode(ctx, chunkID, m.FileID, nil, 0)
	switch status.Code(err) {
	case codes.OK:
	case codes.NotFound:
		return fmt.Errorf("%w: chunk %s: %w", ErrUploadExpired, chunkID, err)
	default:
		return fmt.Errorf("upload: chunk %s: ReplacePipelineNode failed: %w", chunkID, err)
	}
	if minWrite < 1 || rf < minWrite {
		return fmt.Errorf("upload: ReplacePipelineNode returned write quorum %d and replication factor %d", minWrite, rf)
	}

	m.MinWriteReplicas, m.ReplicationFactor = minWrite, rf
	if m.Pipelines == nil {
		m.Pipelines = make(map[string][]metadataclient.Node)
	}
	m.Pipelines[chunkID] = nodes
	if err := s.manifests.Update(m); err != nil {
		return fmt.Errorf("upload: failed to update manifest: %w", err)
	}
	return nil
}

// firstPending returns the index of m's first chunk not yet
// committed, or -1.
func firstPending(m *manifest.UploadManifest) int {
	for i, id := range m.ChunkIDs {
		if !m.ChunkStatus[id] {
			return i
		}
	}
	return -1
}

// uploadPending writes the chunks of m not yet committed, then commits the
// file and deletes the manifest. Committed chunks are reported done up
// front. A chunk is marked done in the manifest only after CommitChunk.
func (s *UploadService) uploadPending(ctx context.Context, m *manifest.UploadManifest, descriptors []chunker.ChunkDescriptor, progress ProgressCallback) (*UploadResult, error) {
	total := len(descriptors)
	result := &UploadResult{
		FileID:      m.FileID,
		FileName:    m.Filename,
		TotalSize:   m.SourceSize,
		ChunksTotal: total,
	}

	var pending []chunker.ChunkDescriptor
	for _, d := range descriptors {
		if !m.ChunkStatus[d.ChunkID] {
			pending = append(pending, d)
			continue
		}
		result.ChunksDone++
		if progress != nil {
			progress(d.ChunkIndex, total, d.Size, nil)
		}
	}

	if len(pending) > 0 {
		file, err := os.Open(m.SourcePath)
		if err != nil {
			return nil, fmt.Errorf("upload: failed to open file: %w", err)
		}
		defer func() { _ = file.Close() }()

		var (
			wg        sync.WaitGroup
			semaphore = make(chan struct{}, s.cfg.MaxParallelUploads)
			mu        sync.Mutex
			cause     error
		)
		for _, desc := range pending {
			wg.Add(1)
			semaphore <- struct{}{}

			go func(d chunker.ChunkDescriptor) {
				defer wg.Done()
				defer func() { <-semaphore }()

				plan := chunkPlan{Chain: m.Pipelines[d.ChunkID], MinWrite: m.MinWriteReplicas, RF: m.ReplicationFactor}
				err := s.uploadChunk(ctx, file, m.FileID, d, plan)
				if err != nil {
					log.Printf("upload: chunk %d (%s) failed: %v", d.ChunkIndex, d.ChunkID, err)
					mu.Lock()
					result.ChunksFailed++
					// An expired upload is the cause that decides what
					// happens to the manifest.
					if cause == nil || errors.Is(err, ErrUploadExpired) {
						cause = err
					}
					mu.Unlock()
					if progress != nil {
						progress(d.ChunkIndex, total, 0, err)
					}
					return
				}

				// The chunk is committed: only now is it done in the manifest.
				if markErr := s.manifests.MarkChunkDone(m.FileID, d.ChunkID); markErr != nil {
					log.Printf("upload: failed to update manifest for chunk %s: %v", d.ChunkID, markErr)
				}
				mu.Lock()
				result.ChunksDone++
				mu.Unlock()
				if progress != nil {
					progress(d.ChunkIndex, total, d.Size, nil)
				}
			}(desc)
		}
		wg.Wait()

		if result.ChunksFailed > 0 {
			result.Error = fmt.Errorf("upload: %d/%d chunks failed: %w", result.ChunksFailed, total, cause)
			return result, result.Error
		}
	}

	if err := s.metadata.CommitFile(ctx, m.FileID, m.SourceSize, nil); err != nil {
		if status.Code(err) == codes.NotFound {
			// Metadata forgot the upload (lease expired or file deleted):
			// no retry or resume can commit it.
			result.Error = fmt.Errorf("%w: CommitFile: %w", ErrUploadExpired, err)
		} else {
			result.Error = fmt.Errorf("upload: CommitFile failed: %w", err)
		}
		return result, result.Error
	}
	if err := s.manifests.Delete(m.FileID); err != nil {
		log.Printf("upload: failed to delete manifest: %v", err)
	}
	return result, nil
}

// dropManifestIfExpired deletes the manifest of fileID when *err is
// ErrUploadExpired (metadata forgot the upload) or ErrNameTaken (metadata
// never had it): either way it can never resume.
func (s *UploadService) dropManifestIfExpired(fileID string, err *error) {
	if !errors.Is(*err, ErrUploadExpired) && !errors.Is(*err, ErrNameTaken) {
		return
	}
	s.deleteManifest(fileID)
}

// deleteManifest deletes the manifest of a failed upload that can never
// resume.
func (s *UploadService) deleteManifest(fileID string) {
	if err := s.manifests.Delete(fileID); err != nil {
		log.Printf("upload: failed to delete manifest of an upload that cannot resume: %v", err)
	}
}

// manifestDescriptors rebuilds the chunk descriptors of m's upload.
func manifestDescriptors(m *manifest.UploadManifest) ([]chunker.ChunkDescriptor, error) {
	if m.ChunkSize <= 0 || int64(len(m.ChunkIDs)) != chunking.ExpectedChunkCount(m.SourceSize, m.ChunkSize) {
		return nil, fmt.Errorf("upload: manifest %s: %d chunk ids do not fit %d bytes in chunks of %d",
			m.FileID, len(m.ChunkIDs), m.SourceSize, m.ChunkSize)
	}
	descriptors := make([]chunker.ChunkDescriptor, len(m.ChunkIDs))
	for i, id := range m.ChunkIDs {
		offset := int64(i) * m.ChunkSize
		descriptors[i] = chunker.ChunkDescriptor{
			ChunkID:    id,
			FileID:     m.FileID,
			ChunkIndex: i,
			Offset:     offset,
			Size:       min(m.ChunkSize, m.SourceSize-offset),
		}
	}
	return descriptors, nil
}

// uploadChunk reads chunk d from file and writes it with writeChunk.
func (s *UploadService) uploadChunk(ctx context.Context, file *os.File, fileID string, d chunker.ChunkDescriptor, p chunkPlan) error {
	data := make([]byte, d.Size)
	if _, err := file.ReadAt(data, d.Offset); err != nil {
		return fmt.Errorf("failed to read chunk %s: %w", d.ChunkID, err)
	}
	return s.writeChunk(ctx, fileID, d, data, p)
}
