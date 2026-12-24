package chunking

import (
	"math"
	"testing"
)

func TestExpectedChunkCount(t *testing.T) {
	const cs = 4
	cases := []struct {
		name      string
		fileSize  int64
		chunkSize int64
		want      int64
	}{
		{"empty file has one chunk", 0, cs, 1},
		{"smaller than one chunk", 3, cs, 1},
		{"exactly one chunk", cs, cs, 1},
		{"exact multiple", 3 * cs, cs, 3},
		{"multiple plus one", 3*cs + 1, cs, 4},
		{"no overflow near max size", math.MaxInt64, math.MaxInt64 / 2, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ExpectedChunkCount(tc.fileSize, tc.chunkSize); got != tc.want {
				t.Errorf("ExpectedChunkCount(%d, %d) = %d, want %d", tc.fileSize, tc.chunkSize, got, tc.want)
			}
		})
	}
}
