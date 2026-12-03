package replication

import (
	"errors"
	"io"

	"github.com/satyam709/distributed-fs/internal/pipeline"
	"github.com/satyam709/distributed-fs/storage/chunk"
)

// frameSize is the ChunkReader frame size for a repair: one pipeline packet.
const frameSize = pipeline.PacketSize

// chunkSource is a pipeline.Source over a verifying ChunkReader.
type chunkSource struct {
	r *chunk.ChunkReader
}

// newChunkSource returns a Source yielding r's frames as packets. An empty
// chunk yields one empty last packet. A reader error, including
// chunk.ErrCorruptBlock, is returned as-is.
func newChunkSource(r *chunk.ChunkReader) pipeline.Source {
	return &chunkSource{r: r}
}

func (s *chunkSource) Next() ([]byte, bool, error) {
	frame, err := s.r.Next()
	if errors.Is(err, io.EOF) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	return frame.Data, frame.IsLast, nil
}
