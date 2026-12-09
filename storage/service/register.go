package service

import (
	"context"
	"log/slog"
	"time"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/storage/metaclient"
)

type StorageNodeRegisterer struct {
	logger     *logging.CLogger
	nodeinfo   NodeInfo
	metaClient metaclient.StorageMetadataClientInterface
}

func NewStorageNodeRegisterer(ni NodeInfo, mc metaclient.StorageMetadataClientInterface) *StorageNodeRegisterer {
	return &StorageNodeRegisterer{
		logger:     logging.NewCLogger().With("component", "NodeRegisterer"),
		nodeinfo:   ni,
		metaClient: mc,
	}
}

// RegisterWithMetadata registers this storage node with the metadata cluster.
// The registration carries a full block report: every stored chunk id and
// the time the list was taken, read before the list so that a chunk
// committed on metadata afterwards is never judged missing. Changes made
// after the list stay in the heartbeat journal and follow incrementally.
// Called during startup. If registration fails, the node will retry via
// heartbeat.
func (s *StorageNodeRegisterer) RegisterWithMetadata(ctx context.Context) error {
	reportTime := time.Now()
	chunkIDs, err := s.nodeinfo.GetChunkList()
	if err != nil {
		return err
	}

	s.logger.Info("StorageNode: registering with metadata",
		slog.String("nodeID", s.nodeinfo.GetNodeID()),
		slog.String("addr", s.nodeinfo.GetGrpcAddr()),
		slog.Int("chunkCount", len(chunkIDs)))

	resp, err := s.metaClient.RegisterNode(ctx, &pb_meta.RegisterNodeRequest{
		NodeId:           s.nodeinfo.GetNodeID(),
		Address:          s.nodeinfo.GetGrpcAddr(),
		FreeSpace:        int64(s.nodeinfo.GetFreeSpace()),
		ChunkIds:         chunkIDs,
		ReportTimeUnixMs: reportTime.UnixMilli(),
		Location:         s.nodeinfo.GetLocation().ToProto(),
	})
	if err != nil {
		return err
	}

	s.logger.Info("StorageNode: registered with metadata",
		slog.String("confirmedNodeID", resp.NodeId))
	return nil
}

// DeregisterFromMetadata asks metadata to drain this node: no new chunks
// are placed on it and its chunks are re-replicated, using it as a source.
// It is an explicit admin action taken while the node is still serving;
// StorageNode.Stop does not call it, so a restart is not mistaken for a
// drain.
func (s *StorageNodeRegisterer) DeregisterFromMetadata(ctx context.Context) error {
	s.logger.Info("StorageNode: deregistering from metadata",
		slog.String("nodeID", s.nodeinfo.GetNodeID()))

	_, err := s.metaClient.DeregisterNode(ctx, &pb_meta.DeregisterNodeRequest{
		NodeId: s.nodeinfo.GetNodeID(),
	})
	if err != nil {
		s.logger.Warn("StorageNode: failed to deregister",
			slog.String("err", err.Error()))
		return err
	}

	s.logger.Info("StorageNode: deregistered from metadata")
	return nil
}
