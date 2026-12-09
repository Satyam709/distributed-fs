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
	"github.com/satyam709/distributed-fs/metadata/leadership"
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

// leaderBarrierTimeout bounds how long a new leader's catch-up barrier may
// wait to be enqueued; a timed-out barrier is retried.
const leaderBarrierTimeout = 10 * time.Second

type MetadataApp struct {
	Config *NodeConfig

	logger *logging.CLogger
	FSM    *fsm.MetadataFSM
	raft   *raft.Raft
	store  *raftboltdb.BoltStore

	// ready gates the leader-local components below: they act only once a
	// new leader's FSM has caught up (see leadership.Readiness).
	ready *leadership.Readiness
	// stopLeadership ends the leadership loop started by Run, which
	// leadershipDone then reports finished.
	stopLeadership context.CancelFunc
	leadershipDone chan struct{}
	// registerDone reports the follower registration loop (see
	// registerWithLeaders), also ended by stopLeadership, finished.
	registerDone chan struct{}

	watcher   *watcher.NodeWatcher
	Scheduler *scheduler.RepairScheduler
	reports   *reconcile.Worker
	collector *gc.Collector

	grpcServer *grpc.Server
	grpcLis    net.Listener

	sourcePlacement placement.PlacementStrategy
	targetPlacement placement.PlacementStrategy

	// wrapStreamLayer, grpcServerOpts and grpcDialOpts are fault-injection
	// hooks (see WithRaftStreamLayer, WithGRPCServerOptions and
	// WithGRPCDialOptions); unset by default.
	wrapStreamLayer StreamLayerWrapper
	grpcServerOpts  []grpc.ServerOption
	grpcDialOpts    []grpc.DialOption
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

// WithRaftStreamLayer wraps the raft transport's TCP stream layer with w,
// so every raft dial and accept goes through it (tests use it to cut a node
// off from its peers). Without it the TCP stream layer is used as is.
func WithRaftStreamLayer(w StreamLayerWrapper) AppOption {
	return func(a *MetadataApp) {
		a.wrapStreamLayer = w
	}
}

// WithGRPCServerOptions adds gRPC server options, applied after the
// server's own (for example interceptors, used by tests to inject
// failures).
func WithGRPCServerOptions(opts ...grpc.ServerOption) AppOption {
	return func(a *MetadataApp) {
		a.grpcServerOpts = append(a.grpcServerOpts, opts...)
	}
}

// WithGRPCDialOptions adds gRPC dial options to the node's own outgoing
// gRPC calls (the follower registration with the leader), for example
// interceptors used by tests to cut the node off.
func WithGRPCDialOptions(opts ...grpc.DialOption) AppOption {
	return func(a *MetadataApp) {
		a.grpcDialOpts = append(a.grpcDialOpts, opts...)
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
		// Release the raft log store, so the same RaftDir can be opened
		// again (bolt holds an exclusive file lock until closed).
		if closeErr := app.store.Close(); closeErr != nil {
			app.logger.Error("bolt store close error", closeErr)
		}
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
		Config:          *a.Config,
		FSM:             a.FSM,
		LogStore:        a.store,
		StableStore:     a.store,
		WrapStreamLayer: a.wrapStreamLayer,
	})
	if err != nil {
		return err
	}
	a.raft = raftIns
	return nil
}

func (a *MetadataApp) initWorkers() {
	a.ready = leadership.NewReadiness(a.raft, leaderBarrierTimeout)
	proposer := &raftProposer{raft: a.raft, ready: a.ready}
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

	a.reports = reconcile.NewWorker(reconcile.NewReconciler(a.FSM, proposer, a.Scheduler, rf))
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
	a.reports.Start(ctx)
	go a.watcher.Start()

	lis, err := net.Listen("tcp", a.Config.GRPCAddr)
	if err != nil {
		return err
	}
	a.grpcLis = lis

	deps := &server.HandlerDeps{
		Raft:              a.raft,
		FSM:               a.FSM,
		Ready:             a.ready,
		Scheduler:         a.Scheduler,
		Watcher:           a.watcher,
		Reports:           a.reports,
		TargetPlacement:   a.targetPlacement,
		Logger:            a.logger,
		ReplicationFactor: a.Config.ReplicationCount(),
		MinWriteReplicas:  a.Config.MinWriteReplicas,
		DeleteBatchLimit:  a.Config.DeleteBatchLimit,
	}
	a.grpcServer = server.NewGRPCServer(deps, a.grpcServerOpts...)
	go func() {
		if err := a.grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			a.logger.Error("gRPC server exited", err)
		}
	}()

	// Leadership is handled only once the gRPC server is bound, so the
	// registration captures the bound gRPC address for redirect trailers.
	// A node that is already leader is handled before Run returns.
	leaderCtx, stop := context.WithCancel(ctx)
	a.stopLeadership = stop
	a.leadershipDone = make(chan struct{})
	if raftutil.IsLeader(a.raft) {
		a.onLeadershipGained(leaderCtx)
	}
	go a.watchLeadership(leaderCtx)
	a.registerDone = make(chan struct{})
	go func() {
		defer close(a.registerDone)
		a.registerWithLeaders(leaderCtx)
	}()

	a.logger.Info("metadata app started", "grpcAddr", a.BoundGRPCAddr())
	return nil
}

// watchLeadership follows this node's leadership changes until ctx ends.
func (a *MetadataApp) watchLeadership(ctx context.Context) {
	defer close(a.leadershipDone)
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
				a.onLeadershipGained(ctx)
			} else {
				a.ready.Reset()
			}
		}
	}
}

// onLeadershipGained prepares a new leader: it starts the liveness grace
// period, waits for the FSM to catch up so the leader-local components may
// act, and re-registers the raft→gRPC mapping so leader redirects work.
func (a *MetadataApp) onLeadershipGained(ctx context.Context) {
	// Start the grace period before anything else so no node is judged on
	// stale (pre-leadership) heartbeats.
	a.watcher.OnLeadershipGained()
	if !a.ready.CatchUp(ctx) {
		a.logger.Warn("leadership ended before the FSM caught up")
		return
	}
	a.logger.Info("leader caught up, re-registering metadata node in FSM")
	a.registerInFSM()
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
// node's raft→gRPC address mapping and location in the replicated FSM.
// Only the leader calls this; followers register through the leader (see
// registerWithLeaders).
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
		Location: a.Config.Location,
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

	// End the leadership loop; it is waited for once raft is down, which
	// also ends a catch-up barrier it may be blocked in.
	if a.stopLeadership != nil {
		a.stopLeadership()
	}

	// Stop background workers first so nothing proposes into a dying raft or
	// holds a handler open while the server drains.
	a.watcher.Stop()
	a.Scheduler.Stop()
	a.collector.Stop()
	a.reports.Stop()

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
	if a.leadershipDone != nil {
		<-a.leadershipDone
	}
	if a.registerDone != nil {
		<-a.registerDone
	}

	if a.store != nil {
		if err := a.store.Close(); err != nil {
			a.logger.Error("bolt store close error", err)
		}
	}

	a.logger.Info("metadata app stopped")
	return nil
}

// raftProposer wraps a *raft.Raft to satisfy watcher.Proposer, which the
// node watcher, repair scheduler, garbage collector and reconciler share.
// It reports leadership only once the leader has caught up (see
// leadership.Readiness), so none of them acts on a stale FSM.
type raftProposer struct {
	raft  *raft.Raft
	ready *leadership.Readiness
}

func (rp *raftProposer) IsLeader() bool {
	return rp.ready.IsLeader()
}

func (rp *raftProposer) Propose(cmd fsm.MetadataCommand) error {
	return fsm.Propose(rp.raft, cmd)
}
