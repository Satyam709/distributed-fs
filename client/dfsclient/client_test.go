package dfsclient

import (
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// BytesDone sums the bytes the service reports, so it never runs backwards
// or past the file, even with concurrent chunks and a short last chunk.
func TestAdaptProgress_BytesDoneMonotonic(t *testing.T) {
	const chunks, chunkSize, lastSize = 50, 1024, 100
	total := int64((chunks-1)*chunkSize + lastSize)

	var seen []ProgressInfo
	cb := adaptProgress(func(info ProgressInfo) { seen = append(seen, info) }, total)

	var wg sync.WaitGroup
	for i := range chunks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			size := int64(chunkSize)
			if i == chunks-1 {
				size = lastSize
			}
			cb(i, chunks, size, nil)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		cb(0, chunks, 0, errors.New("failed attempt"))
	}()
	wg.Wait()

	require.Len(t, seen, chunks+1)
	var prev int64
	for _, info := range seen {
		assert.GreaterOrEqual(t, info.BytesDone, prev)
		assert.Equal(t, total, info.BytesTotal)
		prev = info.BytesDone
	}
	assert.Equal(t, total, prev)
	assert.Nil(t, adaptProgress(nil, total), "no callback, no adapter")
}
