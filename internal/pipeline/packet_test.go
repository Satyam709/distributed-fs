package pipeline

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBytesSource_Boundaries(t *testing.T) {
	cases := []struct {
		size    int
		packets int
	}{
		{0, 1},
		{1, 1},
		{65536, 1},
		{65537, 2},
		{150 * 1024, 3},
	}
	for _, tc := range cases {
		data := make([]byte, tc.size)
		for i := range data {
			data[i] = byte(i % 251)
		}
		src := BytesSource(data)

		var got []byte
		n := 0
		for {
			p, last, err := src.Next()
			require.NoError(t, err, "size %d", tc.size)
			n++
			assert.LessOrEqual(t, len(p), PacketSize, "size %d", tc.size)
			if !last {
				assert.NotEmpty(t, p, "size %d: only the last packet may be empty", tc.size)
			}
			got = append(got, p...)
			if last {
				break
			}
			require.Less(t, n, tc.packets, "size %d: last never set", tc.size)
		}
		assert.Equal(t, tc.packets, n, "size %d", tc.size)
		assert.True(t, bytes.Equal(data, got), "size %d: concatenation differs from input", tc.size)
	}
}

func TestCRC_Castagnoli(t *testing.T) {
	// The standard CRC-32C check value.
	assert.Equal(t, uint32(0xE3069283), CRC([]byte("123456789")))
}
