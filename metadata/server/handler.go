package server

import (
	"encoding/json"
	"errors"

	"github.com/satyam709/distributed-fs/metadata/fsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newCommand serialises the payload and wraps it in a MetadataCommand envelope.
// This is the single place where commands are built before being proposed to Raft.
func newCommand(cmdType fsm.MetadataCmdType, payload any) (fsm.MetadataCommand, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return fsm.MetadataCommand{}, err
	}
	return fsm.MetadataCommand{
		Type:    cmdType,
		Payload: data,
	}, nil
}

// proposeError converts an fsm.Propose failure into a gRPC status. FSM rule
// rejections get a precise code; anything else (raft or encoding failures)
// is Internal. FailedPrecondition is never used here because clients treat
// it as a leader redirect.
func proposeError(action string, err error) error {
	return status.Errorf(proposeErrorCode(err), "%s: %v", action, err)
}

// proposeErrorCode picks the gRPC code for an fsm.Propose failure.
func proposeErrorCode(err error) codes.Code {
	switch {
	case errors.Is(err, fsm.ErrFileNotFound), errors.Is(err, fsm.ErrChunkNotFound):
		return codes.NotFound
	case errors.Is(err, fsm.ErrFileExists), errors.Is(err, fsm.ErrNameExists),
		errors.Is(err, fsm.ErrChunkExists),
		// Already committed with other contents: a retry can never
		// succeed, so this is not Aborted (which clients retry).
		errors.Is(err, fsm.ErrCommitConflict):
		return codes.AlreadyExists
	case errors.Is(err, fsm.ErrInvalidChunkSize), errors.Is(err, fsm.ErrChunkCountMismatch),
		errors.Is(err, fsm.ErrDuplicateChunkID), errors.Is(err, fsm.ErrFileSizeMismatch),
		errors.Is(err, fsm.ErrChunkFileMismatch):
		return codes.InvalidArgument
	case errors.Is(err, fsm.ErrTooFewReplicas):
		return codes.ResourceExhausted
	case errors.Is(err, fsm.ErrChunksIncomplete), errors.Is(err, fsm.ErrChunkNotCommittable):
		return codes.Aborted
	default:
		return codes.Internal
	}
}
