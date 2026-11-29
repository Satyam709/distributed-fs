package chunker

import (
	"os"

	"github.com/google/uuid"
	"github.com/satyam709/distributed-fs/internal/checksum" // Use your internal helper
)

type ChunkDescriptor struct {
	ChunkID    string
	FileID     string
	ChunkIndex int
	Offset     int64
	Size       int64
}

func GenerateDescriptors(filePath string, chunkSize int64) ([]ChunkDescriptor, error) {
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		return nil, err
	}

	totalSize := fileInfo.Size()
	fileID := uuid.New().String() // Section 2: UUID once per file
	// ceil(totalSize/chunkSize) chunks; an empty file still has one
	// zero-length chunk, as the metadata service requires.
	numChunks := int(max((totalSize+chunkSize-1)/chunkSize, 1))

	var descriptors []ChunkDescriptor
	for i := 0; i < numChunks; i++ {
		offset := int64(i) * chunkSize
		size := chunkSize
		if offset+chunkSize > totalSize {
			size = totalSize - offset
		}

		// Section 2: SHA256(file_id + index)
		chunkID := checksum.ComputeChunkID(fileID, i)

		descriptors = append(descriptors, ChunkDescriptor{
			ChunkID:    chunkID,
			FileID:     fileID,
			ChunkIndex: i,
			Offset:     offset,
			Size:       size,
		})
	}
	return descriptors, nil
}
