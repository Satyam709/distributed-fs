// Package chunking holds the file-geometry rules shared by the client and
// the metadata service.
package chunking

// ExpectedChunkCount returns how many chunks a file of fileSize bytes has
// when split into chunkSize-byte chunks: ceil(fileSize/chunkSize), except
// that an empty file still has exactly one (zero-length) chunk.
// fileSize must be non-negative and chunkSize positive.
func ExpectedChunkCount(fileSize, chunkSize int64) int64 {
	n := fileSize / chunkSize
	if fileSize%chunkSize != 0 {
		n++
	}
	return max(n, 1)
}
