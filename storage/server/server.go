// Package server wires up the gRPC transport for the storage node. The
// StorageService implementation lives in storage_handler.go; WriteChunk is
// served by the pipeline stage (storage/pipeline).
package server
