package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/raftutil"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/server"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"google.golang.org/grpc"
)

type MetadataApp struct {
	Config *NodeConfig

	logger *logging.CLogger
	FSM    *fsm.MetadataFSM
	raft   *raft.Raft
	store  *raftboltdb.BoltStore

	watcher    *watcher.NodeWatcher
	Scheduler  *scheduler.RepairScheduler
	reconciler *reconcile.Reconciler

	grpcServer *grpc.Server
	grpcLis    net.Listener

	sourcePlacement placement.PlacementStrategy
	targetPlacement placement.PlacementStrategy
	storageClient   reconcile.StorageClient
}

type AppOption func(*MetadataApp)

func WithLogger(logger *logging.CLogger) AppOption {
	return func(a *MetadataApp) {
		a.logger = logger
	}
}

func WithSourcePlacement(strategy placement.PlacementStrategy) AppOption {
	return func(a *MetadataApp) {
		a.sourcePlacement = strategy
	}
}

func WithTargetPlacement(strategy placement.PlacementStrategy) AppOption {
	return func(a *MetadataApp) {
		a.targetPlacement = strategy
	}
}

func WithStorageClient(client reconcile.StorageClient) AppOption {
	return func(a *MetadataApp) {
		a.storageClient = client
	}
}

func NewMetadataApp(config NodeConfig, opts ...AppOption) (*MetadataApp, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	app := &MetadataApp{
		Config:          &config,
		logger:          logging.NewCLogger().With("component", "MetadataApp"),
		sourcePlacement: placement.LeastLoadedStrategy{},
		targetPlacement: placement.MostFreeSpaceStrategy{},
	}

	for _, opt := range opts {
		opt(app)
	}

	if err := app.initFSM(); err != nil {
		return nil, err
	}

	if err := app.initStore(); err != nil {
		return nil, err
	}

	if err := app.initRaft(); err != nil {
		return nil, err
	}

	app.initWorkers()

	return app, nil
}

func (a *MetadataApp) initFSM() error {
	a.FSM = fsm.NewEmptyMetadataFsm(a.logger)
	return nil
}

func (a *MetadataApp) initStore() error {
	info, err := os.Stat(a.Config.RaftDir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("raftDir does not exist")
	}

	boltStore, err := raftboltdb.New(
		raftboltdb.Options{
			Path: filepath.Join(a.Config.RaftDir, "raft.db"),
		},
	)
	if err != nil {
		return err
	}
	a.store = boltStore
	return nil
}

func (a *MetadataApp) initRaft() error {
	raftIns, err := NewRaftNode(RaftConfig{
		Config:      *a.Config,
		FSM:         a.FSM,
		LogStore:    a.store,
		StableStore: a.store,
	})
	if err != nil {
		return err
	}
	a.raft = raftIns
	return nil
}

func (a *MetadataApp) initWorkers() {
	proposer := &raftProposer{raft: a.raft}
	rf := a.Config.ReplicationCount()

	a.Scheduler = scheduler.NewRepairScheduler(
		a.raft,
		a.FSM,
		a.sourcePlacement,
		a.targetPlacement,
		rf,
	)

	a.watcher = watcher.NewNodeWatcher(
		a.FSM,
		proposer,
		a.Scheduler,
		watcher.WatcherConfig{
			SuspectTimeout: a.Config.SuspectTimeout,
			DeadTimeout:    a.Config.DeadTimeout,
			Interval:       a.Config.WatcherInterval,
		},
	)

	if a.storageClient == nil {
		a.storageClient = reconcile.NewThinStorageClient()
	}
	reconciler, err := reconcile.NewReconciler(
		a.FSM,
		proposer,
		a.Scheduler,
		a.storageClient,
		a.Config.ReconcileDelay,
		rf,
	)
	if err != nil {
		a.logger.FatalError("initWorkers: ", err)
	}
	a.reconciler = reconciler
}

func (a *MetadataApp) Run(ctx context.Context) error {
	a.logger.Info("starting metadata app", "nodeID", a.Config.NodeID)

	if err := raftutil.WaitForLeader(a.raft, 10*time.Second); err != nil {
		return err
	}

	a.Scheduler.Start(ctx)
	go a.watcher.Start()

	lis, err := net.Listen("tcp", a.Config.GRPCAddr)
	if err != nil {
		return err
	}
	a.grpcLis = lis

	deps := &server.HandlerDeps{
		Raft:              a.raft,
		FSM:               a.FSM,
		Scheduler:         a.Scheduler,
		Watcher:           a.watcher,
		Reconciler:        a.reconciler,
		TargetPlacement:   a.targetPlacement,
		Logger:            a.logger,
		ReplicationFactor: a.Config.ReplicationCount(),
	}
	a.grpcServer = server.NewGRPCServer(deps)
	go func() {
		if err := a.grpcServer.Serve(lis); err != nil && err != http.ErrServerClosed {
			a.logger.Error("gRPC server exited", err)
		}
	}()

	// Register metadata node in FSM AFTER gRPC server is bound, so we
	// capture the correct bound gRPC address for redirect trailers.
	// If we are already leader, start the liveness grace period first.
	if raftutil.IsLeader(a.raft) {
		a.watcher.OnLeadershipGained()
	}
	a.registerInFSM()

	// Watch for leadership changes and re-register the raft→gRPC mapping
	// whenever this node becomes leader. This ensures leader redirects
	// work after a leadership transition.
	go func() {
		leaderCh := a.raft.LeaderCh()
		for {
			select {
			case <-ctx.Done():
				return
			case isLeader, ok := <-leaderCh:
				if !ok {
					return
				}
				if isLeader {
					a.logger.Info("became leader, re-registering metadata node in FSM")
					// Start the liveness grace period before anything else so
					// no node is judged on stale (pre-leadership) heartbeats.
					a.watcher.OnLeadershipGained()
					a.registerInFSM()
				}
			}
		}
	}()

	a.logger.Info("metadata app started", "grpcAddr", a.BoundGRPCAddr())
	return nil
}

// BoundGRPCAddr returns the actual address the gRPC server is listening on.
// Only valid after Run() returns successfully. Useful in tests that use ":0"
// to let the OS pick a free port.
func (a *MetadataApp) BoundGRPCAddr() string {
	if a.grpcLis == nil {
		return ""
	}
	return a.grpcLis.Addr().String()
}

// LeaderRaftAddr returns the Raft address of the current leader as seen
// by this node. Only valid after Run(); returns "" if no leader is elected.
func (a *MetadataApp) LeaderRaftAddr() string {
	return raftutil.LeaderAddress(a.raft)
}

// registerInFSM proposes a RegisterMetadataNode command to persist this
// node's raft→gRPC address mapping in the replicated FSM. Only the leader
// should call this; followers silently ignore the proposal.
func (a *MetadataApp) registerInFSM() {
	if !raftutil.IsLeader(a.raft) {
		return
	}
	payload, err := json.Marshal(fsm.CommandRegisterMetadataNode{
		NodeID:   a.Config.NodeID,
		RaftAddr: a.Config.RaftAddr,
		GrpcAddr: a.BoundGRPCAddr(),
	})
	if err != nil {
		a.logger.Error("failed to build RegisterMetadataNode command", err)
		return
	}
	cmd := fsm.MetadataCommand{
		Type:    fsm.CmdRegisterMetadataNode,
		Payload: payload,
	}
	if err := fsm.Propose(a.raft, cmd); err != nil {
		a.logger.Error("failed to register metadata node in FSM", err,
			"nodeID", a.Config.NodeID)
	} else {
		a.logger.Info("metadata node registered in FSM",
			"nodeID", a.Config.NodeID,
			"grpcAddr", a.BoundGRPCAddr())
	}
}

func (a *MetadataApp) Shutdown(ctx context.Context) error {
	a.logger.Info("stopping metadata app")

	if a.grpcServer != nil {
		a.grpcServer.GracefulStop()
	}

	a.watcher.Stop()
	a.Scheduler.Stop()

	if a.raft != nil {
		if err := a.raft.Shutdown().Error(); err != nil {
			a.logger.Error("raft shutdown error", err)
		}
	}

	if a.store != nil {
		if err := a.store.Close(); err != nil {
			a.logger.Error("bolt store close error", err)
		}
	}

	a.logger.Info("metadata app stopped")
	return nil
}

// raftProposer wraps a *raft.Raft to satisfy the watcher.Proposer and
// reconcile.CommandProposer interfaces.
type raftProposer struct {
	raft *raft.Raft
}

func (rp *raftProposer) IsLeader() bool {
	return raftutil.IsLeader(rp.raft)
}

func (rp *raftProposer) Propose(cmd fsm.MetadataCommand) error {
	return fsm.Propose(rp.raft, cmd)
}
