package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/internal/raftutil"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/gc"
	"github.com/satyam709/distributed-fs/metadata/placement"
	"github.com/satyam709/distributed-fs/metadata/reconcile"
	"github.com/satyam709/distributed-fs/metadata/scheduler"
	"github.com/satyam709/distributed-fs/metadata/server"
	"github.com/satyam709/distributed-fs/metadata/watcher"
	"google.golang.org/grpc"
)

// gracefulStopTimeout bounds how long Shutdown waits for in-flight RPCs
// before forcing the gRPC server to stop.
const gracefulStopTimeout = 10 * time.Second

type MetadataApp struct {
	Config *NodeConfig

	logger *logging.CLogger
	FSM    *fsm.MetadataFSM
	raft   *raft.Raft
	store  *raftboltdb.BoltStore

	watcher    *watcher.NodeWatcher
	Scheduler  *scheduler.RepairScheduler
	reconciler *reconcile.Reconciler
	collector  *gc.Collector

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
		proposer,
		a.FSM,
		a.sourcePlacement,
		a.targetPlacement,
		scheduler.SchedulerConfig{
			ReplicationFactor: rf,
			MaxAttempts:       a.Config.MaxRepairAttempts,
			TickInterval:      a.Config.RepairTickInterval,
			JobTimeout:        a.Config.RepairJobTimeout,
			RescanInterval:    a.Config.RepairRescanInterval,
			DoneRetention:     a.Config.DoneJobRetention,
		},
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

	a.collector = gc.NewCollector(a.FSM, proposer, gc.Config{
		UploadLeaseTTL: a.Config.UploadLeaseTTL,
		Interval:       a.Config.GCInterval,
	})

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

	// A leader may legitimately not exist yet (e.g. the rest of the cluster
	// is still booting). Do not fail startup: handlers already return
	// Unavailable or a redirect, and the leadership loop below registers
	// this node once it wins an election.
	if err := raftutil.WaitForLeader(a.raft, 10*time.Second); err != nil {
		a.logger.Warn("no raft leader yet; starting anyway", "nodeID", a.Config.NodeID, "err", err)
	}

	a.Scheduler.Start(ctx)
	a.collector.Start(ctx)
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
		DeleteBatchLimit:  a.Config.DeleteBatchLimit,
	}
	a.grpcServer = server.NewGRPCServer(deps)
	go func() {
		if err := a.grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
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

// AdvertisedGRPCAddr returns the gRPC address other parties (clients, other
// metadata nodes issuing redirects) should use to reach this node. It is
// GRPCAdvertise when configured; otherwise the bound address, with an
// unspecified host (0.0.0.0, ::, or empty) replaced by os.Hostname().
func (a *MetadataApp) AdvertisedGRPCAddr() string {
	if a.Config.GRPCAdvertise != "" {
		return a.Config.GRPCAdvertise
	}
	addr := a.BoundGRPCAddr()
	if addr == "" {
		addr = a.Config.GRPCAddr
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		if hn, herr := os.Hostname(); herr == nil && hn != "" {
			host = hn
		} else {
			return addr
		}
	}
	return net.JoinHostPort(host, port)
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
	// Key by the advertised raft address: that is what raft.Leader() reports
	// on every other node, so followers can resolve it for redirects.
	grpcAddr := a.AdvertisedGRPCAddr()
	payload, err := json.Marshal(fsm.CommandRegisterMetadataNode{
		NodeID:   a.Config.NodeID,
		RaftAddr: a.Config.RaftAdvertiseAddr(),
		GrpcAddr: grpcAddr,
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
			"grpcAddr", grpcAddr)
	}
}

func (a *MetadataApp) Shutdown(ctx context.Context) error {
	a.logger.Info("stopping metadata app")

	// Stop background workers first so nothing proposes into a dying raft or
	// holds a handler open while the server drains.
	a.watcher.Stop()
	a.Scheduler.Stop()
	a.collector.Stop()
	a.reconciler.Stop()

	if a.grpcServer != nil {
		done := make(chan struct{})
		go func() {
			a.grpcServer.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(gracefulStopTimeout):
			a.logger.Warn("gRPC graceful stop timed out; forcing stop", "timeout", gracefulStopTimeout)
			a.grpcServer.Stop()
			<-done
		}
	}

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

// raftProposer wraps a *raft.Raft to satisfy the watcher.Proposer (shared by
// the repair scheduler) and reconcile.CommandProposer interfaces.
type raftProposer struct {
	raft *raft.Raft
}

func (rp *raftProposer) IsLeader() bool {
	return raftutil.IsLeader(rp.raft)
}

func (rp *raftProposer) Propose(cmd fsm.MetadataCommand) error {
	return fsm.Propose(rp.raft, cmd)
}
