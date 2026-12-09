package server

import (
	"context"
	"errors"

	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ReportRepairResult records a storage node's repair outcome. The scheduler
// proposes every resulting state change itself.
func (h *MetadataServiceHandler) ReportRepairResult(ctx context.Context, req *pb.ReportRepairResultRequest) (*pb.ReportRepairResultResponse, error) {
	if !h.isLeader() {
		return nil, h.leaderRedirect(ctx)
	}
	// The scheduler reads the job from the FSM: wait until it holds what
	// earlier leaders committed, or a new leader could answer NotFound,
	// which the node treats as final, or ignore the report as stale.
	if err := h.awaitApplied(ctx); err != nil {
		return nil, err
	}
	err := h.deps.Scheduler.OnJobComplete(scheduler.RepairReport{
		JobID:         req.JobId,
		TargetNodeID:  req.TargetNodeId,
		DispatchToken: req.DispatchToken,
		Success:       req.JobSucceed,
		Error:         req.Error,
	})
	if err != nil {
		if errors.Is(err, fsm.ErrJobNotFound) {
			return nil, status.Errorf(codes.NotFound, "repair job not found: %s", req.JobId)
		}
		return nil, status.Errorf(codes.Internal, "recording repair result: %v", err)
	}
	return &pb.ReportRepairResultResponse{Success: true}, nil
}
