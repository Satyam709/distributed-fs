package storage

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	pb_storage "github.com/satyam709/distributed-fs/gen/proto/storage/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/storage/metaclient"
	"github.com/satyam709/distributed-fs/storage/pipeline"
	"github.com/satyam709/distributed-fs/storage/replication"
	"github.com/satyam709/distributed-fs/storage/server"
	"github.com/satyam709/distributed-fs/storage/service"
	"github.com/satyam709/distributed-fs/storage/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

var (
	_ service.NodeInfo     = (*StorageNode)(nil)
	_ service.ChunkDeleter = (store.Store)(nil)
)

const (
	// maxRecvMsgSize caps an inbound gRPC message. Chunk data is streamed
	// in frames well below it.
	maxRecvMsgSize = 8 << 20
	// heartbeatStopWait bounds the wait for the beat loop to exit on Stop.
	// Stopping cancels its RPCs and its delete loop, so it exits promptly.
	heartbeatStopWait = 5 * time.Second
)

// StorageNode is the top-level runtime for a storage service instance.
// It owns the gRPC server lifecycle and wires the StorageService, PeerDialer,
// pipeline Stage and Replication Manager together.
type StorageNode struct {
	config             StorageNodeConfig
	logger             *logging.CLogger
	store              store.Store
	metaClient         metaclient.StorageMetadataClientInterface
	grpcServer         *grpc.Server
	grpcLis            net.Listener
	peerDialer         *replication.PeerDialer
	replicationManager *replication.ReplicationManager
	stage              *pipeline.Stage
	registerer         service.NodeRegisterer
	journal            *service.Journal
	heartbeatSender    *service.HeartbeatSender
	serverOpts         []grpc.ServerOption
	dialOpts           []grpc.DialOption
	stopOnce           sync.Once
}

// NodeOption adjusts a StorageNode at construction.
type NodeOption func(*StorageNode)

// WithServerOptions adds gRPC server options, applied after the node's own
// (for example interceptors, used by tests to inject failures).
func WithServerOptions(o ...grpc.ServerOption) NodeOption {
	return func(s *StorageNode) {
		s.serverOpts = append(s.serverOpts, o...)
	}
}

// WithDialOptions adds gRPC dial options to the node's PeerDialer, applied
// after its own (for example interceptors, used by tests to inject
// failures). The metadata client is built by the caller: pass the same
// options to metaclient.NewMetadataClient so they reach it too.
func WithDialOptions(o ...grpc.DialOption) NodeOption {
	return func(s *StorageNode) {
		s.dialOpts = append(s.dialOpts, o...)
	}
}

// NewStorageNode constructs a StorageNode. journal must be the change
// listener of store (see store.WithChangeListener), registered before
// Recover, so that heartbeats report every chunk added or removed. Returns an
// error if any argument is nil. Call Start to bind and begin serving.
func NewStorageNode(cfg StorageNodeConfig, logger *logging.CLogger, store store.Store, metaClient metaclient.StorageMetadataClientInterface, journal *service.Journal, opts ...NodeOption) (*StorageNode, error) {
	if store == nil {
		return nil, errors.New("StorageNode: store must not be nil")
	}
	if logger == nil {
		return nil, errors.New("StorageNode: logger must not be nil")
	}
	if metaClient == nil {
		return nil, errors.New("StorageNode: metaClient must not be nil")
	}
	if journal == nil {
		return nil, errors.New("StorageNode: journal must not be nil")
	}

	node := &StorageNode{
		config:     cfg,
		store:      store,
		logger:     logger,
		metaClient: metaClient,
		journal:    journal,
	}
	for _, opt := range opts {
		opt(node)
	}

	node.peerDialer = replication.NewPeerDialer(node.dialOpts...)
	node.replicationManager = replication.NewReplicationManager(node.peerDialer, store, metaClient, cfg.NodeID)
	node.stage = pipeline.NewStage(pipeline.StageConfig{
		NodeID:     cfg.NodeID,
		Window:     cfg.PipelineWindow,
		AckTimeout: cfg.PipelineAckTimeout,
	}, store, node.peerDialer, pipeline.NewRegistry(), logger)
	return node, nil
}

// GetNodeID returns the unique identifier for this storage node.
// Implements the heartbeat.NodeInfo interface.
func (s *StorageNode) GetNodeID() string {
	return s.config.NodeID
}

// GetFreeSpace returns the available disk space in bytes.
// Implements the heartbeat.NodeInfo interface.
func (s *StorageNode) GetFreeSpace() uint64 {
	space, err := s.store.FreeSpace()
	if err != nil {
		s.logger.Warn("failed to get free space", slog.String("err", err.Error()))
		return 0
	}
	return space
}

// GetChunkCount returns the number of chunks currently stored on this node.
// Implements the heartbeat.NodeInfo interface.
func (s *StorageNode) GetChunkCount() uint32 {
	chunks, err := s.store.List()
	if err != nil {
		s.logger.Warn("failed to list chunks", slog.String("err", err.Error()))
		return 0
	}
	return uint32(len(chunks))
}

// GetChunkList returns the IDs of chunks currently stored on this node.
// Implements the service.NodeInfo interface.
func (s *StorageNode) GetChunkList() ([]string, error) {
	return s.store.List()
}

// GetGrpcAddr returns this node's effective gRPC address for external
// communication. If AdvertiseAddr is configured, it is returned to allow
// nodes behind NAT/Docker to advertise a routable address while binding
// locally to a different one. Otherwise, returns the real listener address
// (after Start) or the configured GRPCAddr (before Start).
func (s *StorageNode) GetGrpcAddr() string {
	if s.config.AdvertiseAddr != "" {
		return s.config.AdvertiseAddr
	}
	if s.grpcLis != nil {
		return s.grpcLis.Addr().String()
	}
	return s.config.GRPCAddr
}

// GetLocation returns where this node runs, as configured.
// Implements the service.NodeInfo interface.
func (s *StorageNode) GetLocation() topology.Location {
	return s.config.Location
}

// BoundAddr returns the actual address the node is listening on.
// Only valid after Start() returns. Useful in integration tests.
func (s *StorageNode) BoundAddr() string {
	if s.grpcLis == nil {
		return ""
	}
	return s.grpcLis.Addr().String()
}

// Start binds the TCP listener, wires gRPC services, registers with metadata,
// and launches the server in a goroutine. It returns immediately; use Stop to
// initiate graceful shutdown. If Start fails after binding, the listener is
// closed.
//
// The listener is bound BEFORE registration so that GetGrpcAddr() returns the
// real address — critical when the config uses ":0" for OS-assigned ports.
func (s *StorageNode) Start() (err error) {
	if err := s.config.Validate(); err != nil {
		return err
	}

	// 1. Bind listener FIRST so the real address is available.
	s.logger.Info("StorageNode: binding TCP listener", slog.String("addr", s.config.GRPCAddr))

	listener, err := net.Listen("tcp", s.config.GRPCAddr)
	if err != nil {
		s.logger.Error("StorageNode: failed to bind listener", err,
			slog.String("addr", s.config.GRPCAddr))
		return err
	}
	s.grpcLis = listener
	defer func() {
		if err != nil {
			_ = listener.Close()
			s.grpcLis, s.grpcServer = nil, nil
		}
	}()

	// 2. Wire gRPC services.
	s.grpcServer = grpc.NewServer(append(serverOptions(s.config), s.serverOpts...)...)

	storageServer, err := server.NewStorageServerHandler(s.store, s.logger, s.metaClient, s.config.NodeID, s.stage)
	if err != nil {
		return err
	}
	pb_storage.RegisterStorageServiceServer(s.grpcServer, storageServer)

	s.replicationManager.Start()

	s.logger.Info("StorageNode: gRPC server starting",
		slog.String("addr", s.grpcLis.Addr().String()),
		slog.Duration("connectionTimeout", s.config.Timeout),
	)

	go func() {
		if err := s.grpcServer.Serve(listener); err != nil {
			s.logger.Error("StorageNode: gRPC server exited with error", err)
		}
	}()

	// 3. Register with metadata AFTER listener is bound — GetGrpcAddr()
	//    now returns the real address, not ":0".
	ctx := context.Background()
	s.registerer = service.NewStorageNodeRegisterer(s, s.metaClient)

	registerErr := s.registerer.RegisterWithMetadata(ctx)
	if registerErr != nil {
		s.logger.Warn("StorageNode: failed to register with metadata, will retry on heartbeat",
			slog.String("err", registerErr.Error()))
	}

	// 4. Start heartbeat loop.
	s.heartbeatSender = service.NewHeartbeatSender(
		service.HeartbeatConfig{
			Interval:           s.config.HeartbeatInterval,
			FullReportInterval: s.config.FullBlockReportInterval,
		},
		s.metaClient,
		s,
		s.replicationManager,
		s.registerer,
		s.journal,
		s.store,
	)
	if registerErr != nil {
		s.heartbeatSender.RegisterPending()
	}
	s.heartbeatSender.Start(ctx)

	s.logger.Info("StorageNode: server is up and accepting connections",
		slog.String("addr", s.grpcLis.Addr().String()),
		slog.String("nodeID", s.config.NodeID))
	return nil
}

// serverOptions returns the gRPC server options: bounded inbound messages,
// server-side keepalive pings that close dead and idle connections, and the
// client keepalive enforcement policy.
func serverOptions(cfg StorageNodeConfig) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ConnectionTimeout(cfg.Timeout),
		grpc.MaxRecvMsgSize(maxRecvMsgSize),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:              30 * time.Second,
			Timeout:           10 * time.Second,
			MaxConnectionIdle: 5 * time.Minute,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	}
}

// Stop shuts the node down: it stops the heartbeat so no new instructions
// arrive, drains in-flight RPCs for up to ShutdownTimeout, then stops the
// repair workers, peer connections and metadata client. Stop before Start is
// a no-op; repeated calls are safe.
//
// Stop does not deregister: metadata treats DeregisterNode as a drain that
// re-replicates everything from this node, which a restart must not
// trigger. Metadata notices the absence through its dead timeout; a drain
// is an explicit admin action taken while the node is still serving.
//
// Worst case Stop takes heartbeatStopWait + ShutdownTimeout plus the time
// in-flight repair copies take to observe cancellation.
func (s *StorageNode) Stop() {
	if s.grpcServer == nil {
		return
	}
	s.stopOnce.Do(s.shutdown)
}

func (s *StorageNode) shutdown() {
	s.logger.Info("StorageNode: initiating graceful shutdown")

	if s.heartbeatSender != nil {
		ctx, cancel := context.WithTimeout(context.Background(), heartbeatStopWait)
		s.heartbeatSender.StopAndWait(ctx)
		cancel()
	}

	s.stopServer()
	s.replicationManager.Stop()
	s.peerDialer.CloseAll()
	if err := s.metaClient.Close(); err != nil {
		s.logger.Warn("StorageNode: failed to close metadata client", slog.String("err", err.Error()))
	}
	s.logger.Info("StorageNode: stopped")
}

// stopServer lets in-flight RPCs finish for up to ShutdownTimeout, then
// cancels the rest.
func (s *StorageNode) stopServer() {
	done := make(chan struct{})
	go func() {
		s.grpcServer.GracefulStop()
		close(done)
	}()
	timer := time.NewTimer(s.config.ShutdownTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		s.logger.Warn("StorageNode: graceful stop timed out, cancelling in-flight RPCs",
			slog.Duration("timeout", s.config.ShutdownTimeout))
		s.grpcServer.Stop()
		<-done
	}
}
