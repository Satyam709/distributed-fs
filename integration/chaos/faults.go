//go:build chaos || integration

package chaos

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	testutil "github.com/satyam709/distributed-fs/integration/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Node kinds, as Injector actions name them.
const (
	metaKind    = "meta"
	storageKind = "storage"
)

// Fault budget: at most this many nodes of a kind are down (killed) or
// isolated at once, so RF 3 / W 2 writes and a raft majority stay
// possible.
const (
	maxMetaFaults    = 1
	maxStorageFaults = 2
)

// ErrFaultBudget is returned by an action that would take more nodes of a
// kind down or isolate more of them than the budget allows.
var ErrFaultBudget = errors.New("chaos: fault budget exceeded")

// errIsolated fails raft dials of an isolated node.
var errIsolated = errors.New("chaos: node isolated")

// ---------------------------------------------------------------------------
// Switch
// ---------------------------------------------------------------------------

// Switch is one node's fault state. While it is isolated the node can
// neither serve nor send gRPC calls (they fail with codes.Unavailable,
// in-flight streams included) and its raft transport refuses to dial or
// accept, its open raft connections closed. Otherwise every gRPC call it
// serves or sends is held back by Delay first. The delay does not apply to
// raft traffic.
type Switch struct {
	name     string
	isolated atomic.Bool
	delay    atomic.Int64 // time.Duration

	mu    sync.Mutex
	conns map[*trackedConn]struct{} // open raft conns, closed on isolation
}

// NewSwitch returns a healthy switch for the node called name (in errors).
func NewSwitch(name string) *Switch {
	return &Switch{name: name, conns: map[*trackedConn]struct{}{}}
}

// Isolated reports whether the node is isolated.
func (s *Switch) Isolated() bool { return s.isolated.Load() }

// Delay returns the latency added to the node's gRPC calls.
func (s *Switch) Delay() time.Duration { return time.Duration(s.delay.Load()) }

// SetDelay sets the latency added to the node's gRPC calls; 0 removes it.
func (s *Switch) SetDelay(d time.Duration) { s.delay.Store(int64(d)) }

// SetIsolated isolates the node or ends its isolation. Isolating it closes
// its open raft connections.
func (s *Switch) SetIsolated(on bool) {
	s.isolated.Store(on)
	if !on {
		return
	}
	s.mu.Lock()
	open := make([]*trackedConn, 0, len(s.conns))
	for c := range s.conns {
		open = append(open, c)
	}
	s.mu.Unlock()
	for _, c := range open {
		_ = c.Close()
	}
}

// gate holds a call back by the delay, or fails it while isolated.
func (s *Switch) gate(ctx context.Context) error {
	if err := s.check(); err != nil {
		return err
	}
	if d := s.Delay(); d > 0 {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
		return s.check()
	}
	return nil
}

func (s *Switch) check() error {
	if s.Isolated() {
		return status.Errorf(codes.Unavailable, "chaos: %s is isolated", s.name)
	}
	return nil
}

// ServerOptions returns the interceptors that apply the switch to the
// calls a gRPC server serves.
func (s *Switch) ServerOptions() []grpc.ServerOption {
	unary := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := s.gate(ctx); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
	stream := func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := s.gate(ss.Context()); err != nil {
			return err
		}
		return handler(srv, &serverStream{ServerStream: ss, sw: s})
	}
	return []grpc.ServerOption{grpc.ChainUnaryInterceptor(unary), grpc.ChainStreamInterceptor(stream)}
}

// DialOptions returns the interceptors that apply the switch to the calls
// a gRPC client sends.
func (s *Switch) DialOptions() []grpc.DialOption {
	unary := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if err := s.gate(ctx); err != nil {
			return err
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	stream := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if err := s.gate(ctx); err != nil {
			return nil, err
		}
		cs, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, err
		}
		return &clientStream{ClientStream: cs, sw: s}, nil
	}
	return []grpc.DialOption{grpc.WithChainUnaryInterceptor(unary), grpc.WithChainStreamInterceptor(stream)}
}

// serverStream fails a stream's messages once its node is isolated.
type serverStream struct {
	grpc.ServerStream
	sw *Switch
}

func (s *serverStream) SendMsg(m any) error {
	if err := s.sw.check(); err != nil {
		return err
	}
	return s.ServerStream.SendMsg(m)
}

func (s *serverStream) RecvMsg(m any) error {
	if err := s.sw.check(); err != nil {
		return err
	}
	return s.ServerStream.RecvMsg(m)
}

// clientStream fails a stream's messages once its node is isolated.
type clientStream struct {
	grpc.ClientStream
	sw *Switch
}

func (s *clientStream) SendMsg(m any) error {
	if err := s.sw.check(); err != nil {
		return err
	}
	return s.ClientStream.SendMsg(m)
}

func (s *clientStream) RecvMsg(m any) error {
	if err := s.sw.check(); err != nil {
		return err
	}
	return s.ClientStream.RecvMsg(m)
}

// WrapStreamLayer wraps a raft stream layer: while the switch is isolated,
// Dial fails and accepted connections are closed at once. Connections
// opened through it are tracked and closed when isolation starts. It is a
// metadata.StreamLayerWrapper.
func (s *Switch) WrapStreamLayer(inner raft.StreamLayer) raft.StreamLayer {
	return &isolatingLayer{StreamLayer: inner, sw: s}
}

type isolatingLayer struct {
	raft.StreamLayer
	sw *Switch
}

func (l *isolatingLayer) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	if l.sw.Isolated() {
		return nil, errIsolated
	}
	c, err := l.StreamLayer.Dial(addr, timeout)
	if err != nil {
		return nil, err
	}
	return l.sw.track(c)
}

func (l *isolatingLayer) Accept() (net.Conn, error) {
	for {
		c, err := l.StreamLayer.Accept()
		if err != nil {
			return nil, err
		}
		if tc, err := l.sw.track(c); err == nil {
			return tc, nil
		}
	}
}

// track registers c to be closed when isolation starts. If the switch is
// already isolated, it closes c and fails.
func (s *Switch) track(c net.Conn) (net.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Isolated() {
		_ = c.Close()
		return nil, errIsolated
	}
	tc := &trackedConn{Conn: c, sw: s}
	s.conns[tc] = struct{}{}
	return tc, nil
}

type trackedConn struct {
	net.Conn
	sw   *Switch
	once sync.Once
	err  error
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.sw.mu.Lock()
		delete(c.sw.conns, c)
		c.sw.mu.Unlock()
		c.err = c.Conn.Close()
	})
	return c.err
}

// ---------------------------------------------------------------------------
// Injector
// ---------------------------------------------------------------------------

// Injector applies faults to a Cluster. Its actions are safe to call from
// a goroutine other than the test's (they never fail the test; errors are
// returned), but they run one at a time. Every action is logged with the
// time since the injector was made (a monotonic clock reading).
//
// It never lets more than 1 metadata node or 2 storage nodes be down or
// isolated at once: an action that would fails with ErrFaultBudget.
type Injector struct {
	c     *Cluster
	logf  func(string, ...any)
	start time.Time

	mu       sync.Mutex // serialises actions; guards the fields below
	rng      *rand.Rand
	killed   map[string]map[int]bool
	isolated map[string]map[int]bool
	// faulted holds every node ever killed or isolated, healed or not.
	faulted map[string]map[int]bool
	// preferred are the chunks FlipByte flips first (the pinned file's,
	// see PreferChunks); flipped are the chunks it ever flipped.
	preferred map[string]bool
	flipped   map[string]bool
}

// NewInjector returns an injector for c that draws its random choices from
// rng and logs its actions with log.
func NewInjector(c *Cluster, rng *rand.Rand, log func(string, ...any)) *Injector {
	return &Injector{
		c: c, logf: log, start: time.Now(), rng: rng,
		killed:    map[string]map[int]bool{metaKind: {}, storageKind: {}},
		isolated:  map[string]map[int]bool{metaKind: {}, storageKind: {}},
		faulted:   map[string]map[int]bool{metaKind: {}, storageKind: {}},
		preferred: map[string]bool{},
		flipped:   map[string]bool{},
	}
}

// PreferChunks makes FlipByte flip one of ids, when the node holds one,
// before any other chunk (see flipOrder).
func (in *Injector) PreferChunks(ids []string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	for _, id := range ids {
		in.preferred[id] = true
	}
}

// EverFaulted returns the sorted indices of the nodes of kind that were
// ever killed or isolated, whether or not they have recovered since. A
// slow link does not count.
func (in *Injector) EverFaulted(kind string) []int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return slices.Sorted(maps.Keys(in.faulted[kind]))
}

func (in *Injector) log(format string, args ...any) {
	in.logf("chaos [%8.3fs] "+format, append([]any{time.Since(in.start).Seconds()}, args...)...)
}

// switchFor returns the switch of node i of kind.
func (in *Injector) switchFor(kind string, i int) (*Switch, error) {
	var sws []*Switch
	switch kind {
	case metaKind:
		sws = in.c.Meta
	case storageKind:
		sws = in.c.Storage
	default:
		return nil, fmt.Errorf("chaos: unknown node kind %q", kind)
	}
	if i < 0 || i >= len(sws) {
		return nil, fmt.Errorf("chaos: no %s node %d", kind, i)
	}
	return sws[i], nil
}

// admit checks that node i of kind may go down or be isolated without
// exceeding the budget. Callers hold in.mu.
func (in *Injector) admit(kind string, i int) error {
	if in.killed[kind][i] || in.isolated[kind][i] {
		return nil // already counted
	}
	faulty := map[int]bool{}
	for j := range in.killed[kind] {
		faulty[j] = true
	}
	for j := range in.isolated[kind] {
		faulty[j] = true
	}
	limit := maxStorageFaults
	if kind == metaKind {
		limit = maxMetaFaults
	}
	if len(faulty) >= limit {
		return fmt.Errorf("%w: %s %d would make %d of at most %d faulty", ErrFaultBudget, kind, i, len(faulty)+1, limit)
	}
	return nil
}

// refuse logs a refused action and returns err.
func (in *Injector) refuse(action string, err error) error {
	in.log("%s refused: %v", action, err)
	return err
}

// KillStorage stops storage node i, keeping its data. Killing a killed
// node does nothing.
func (in *Injector) KillStorage(i int) error {
	return in.kill(storageKind, i, func(_ testutil.TB) { in.c.Full.StopStorageNode(i) })
}

// RestartStorage restarts killed storage node i on its data directory. It
// does nothing if the node is not killed.
func (in *Injector) RestartStorage(i int) error {
	return in.restart(storageKind, i, func(tb testutil.TB) { in.c.Full.RestartStorageNode(tb, i) })
}

// KillMeta stops metadata node i, keeping its raft state. Killing a killed
// node does nothing.
func (in *Injector) KillMeta(i int) error {
	return in.kill(metaKind, i, func(_ testutil.TB) { in.c.Full.MetaCluster.StopMetaNode(i) })
}

// RestartMeta restarts killed metadata node i from its raft state. It does
// nothing if the node is not killed.
func (in *Injector) RestartMeta(i int) error {
	return in.restart(metaKind, i, func(tb testutil.TB) { in.c.Full.MetaCluster.RestartMetaNode(tb, i) })
}

func (in *Injector) kill(kind string, i int, stop func(testutil.TB)) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	action := fmt.Sprintf("kill %s %d", kind, i)
	if _, err := in.switchFor(kind, i); err != nil {
		return in.refuse(action, err)
	}
	if in.killed[kind][i] {
		return nil
	}
	if err := in.admit(kind, i); err != nil {
		return in.refuse(action, err)
	}
	in.log("%s", action)
	if err := in.underCluster(stop); err != nil {
		in.log("%s failed: %v", action, err)
		return err
	}
	in.killed[kind][i] = true
	in.faulted[kind][i] = true
	return nil
}

func (in *Injector) restart(kind string, i int, start func(testutil.TB)) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	action := fmt.Sprintf("restart %s %d", kind, i)
	if _, err := in.switchFor(kind, i); err != nil {
		return in.refuse(action, err)
	}
	if !in.killed[kind][i] {
		return nil
	}
	in.log("%s", action)
	if err := in.underCluster(start); err != nil {
		in.log("%s failed: %v", action, err)
		return err
	}
	delete(in.killed[kind], i)
	in.log("%s done", action)
	return nil
}

// underCluster runs fn under the cluster lock with a TB that turns Fatalf
// into a returned error, so it is safe off the test goroutine.
func (in *Injector) underCluster(fn func(testutil.TB)) (err error) {
	in.c.mu.Lock()
	defer in.c.mu.Unlock()
	tb := &actionTB{logf: in.log}
	defer func() {
		if r := recover(); r != nil {
			f, ok := r.(actionFailure)
			if !ok {
				panic(r)
			}
			err = f.err
		}
	}()
	fn(tb)
	return nil
}

// Isolate isolates node i of kind ("meta" or "storage"): see Switch.
// Isolating an isolated node does nothing.
func (in *Injector) Isolate(kind string, i int) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	action := fmt.Sprintf("isolate %s %d", kind, i)
	sw, err := in.switchFor(kind, i)
	if err != nil {
		return in.refuse(action, err)
	}
	if in.isolated[kind][i] {
		return nil
	}
	if err := in.admit(kind, i); err != nil {
		return in.refuse(action, err)
	}
	in.log("%s", action)
	sw.SetIsolated(true)
	in.isolated[kind][i] = true
	in.faulted[kind][i] = true
	return nil
}

// Heal ends the isolation and removes the slow link of node i of kind. It
// is idempotent: healing a healthy node does nothing. It does not restart
// a killed node (see RestartMeta and RestartStorage).
func (in *Injector) Heal(kind string, i int) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	sw, err := in.switchFor(kind, i)
	if err != nil {
		return in.refuse(fmt.Sprintf("heal %s %d", kind, i), err)
	}
	if !sw.Isolated() && sw.Delay() == 0 {
		return nil
	}
	in.log("heal %s %d", kind, i)
	sw.SetIsolated(false)
	sw.SetDelay(0)
	delete(in.isolated[kind], i)
	return nil
}

// HealAll heals every node and restarts every killed one.
func (in *Injector) HealAll() error {
	var errs []error
	for i := range in.c.Meta {
		errs = append(errs, in.Heal(metaKind, i))
	}
	for i := range in.c.Storage {
		errs = append(errs, in.Heal(storageKind, i))
	}
	for i := range in.c.Meta {
		errs = append(errs, in.RestartMeta(i))
	}
	for i := range in.c.Storage {
		errs = append(errs, in.RestartStorage(i))
	}
	return errors.Join(errs...)
}

// SlowLink adds latency d to every gRPC call node i of kind serves or
// sends, until Heal. A slow node is not counted as faulty.
func (in *Injector) SlowLink(kind string, i int, d time.Duration) error {
	in.mu.Lock()
	defer in.mu.Unlock()
	action := fmt.Sprintf("slow link %s %d by %v", kind, i, d)
	sw, err := in.switchFor(kind, i)
	if err != nil {
		return in.refuse(action, err)
	}
	in.log("%s", action)
	sw.SetDelay(d)
	return nil
}

// FlipByte flips one byte, at a random offset, of a random chunk stored on
// storage node storageIdx, in the chunk's file on disk, and returns the
// chunk's ID. The node's index of the chunk is untouched, so the node
// serves (or detects) a corrupt replica.
func (in *Injector) FlipByte(storageIdx int) (string, error) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if _, err := in.switchFor(storageKind, storageIdx); err != nil {
		return "", in.refuse(fmt.Sprintf("flip byte on storage %d", storageIdx), err)
	}
	in.c.mu.Lock()
	st, dir := in.c.Full.Store(storageIdx), in.c.Full.StorageDir(storageIdx)
	in.c.mu.Unlock()

	ids, err := st.List()
	if err != nil {
		return "", fmt.Errorf("chaos: list chunks of storage %d: %w", storageIdx, err)
	}
	// Chunks may vanish (deleted, quarantined) or be empty; try them in
	// order until one is flipped.
	for _, id := range flipOrder(ids, in.preferred, in.flipped, in.rng) {
		off, err := in.flipChunk(st.PathForChunk, dir, id)
		if err != nil {
			continue
		}
		in.flipped[id] = true
		pinned := ""
		if in.preferred[id] {
			pinned = " (pinned file)"
		}
		in.log("flip byte on storage %d: chunk %s%s offset %d", storageIdx, id, pinned, off)
		return id, nil
	}
	err = fmt.Errorf("chaos: storage %d has no chunk to flip (%d listed)", storageIdx, len(ids))
	return "", in.refuse(fmt.Sprintf("flip byte on storage %d", storageIdx), err)
}

// FlipTarget picks the storage node a byte flip goes to: one holding a
// preferred chunk not yet flipped, if a running node does, else any node.
// A file's chunks all go to the same RF nodes (placement ranks the nodes
// once per upload), so without this most flips would miss the pinned file.
func (in *Injector) FlipTarget() int {
	in.mu.Lock()
	defer in.mu.Unlock()
	var holders []int
	for i := range NumStorage {
		if in.killed[storageKind][i] {
			continue
		}
		in.c.mu.Lock()
		st := in.c.Full.Store(i)
		in.c.mu.Unlock()
		ids, err := st.List()
		if err != nil {
			continue
		}
		if slices.ContainsFunc(ids, func(id string) bool { return in.preferred[id] && !in.flipped[id] }) {
			holders = append(holders, i)
		}
	}
	return pickFlipNode(holders, in.rng)
}

// pickFlipNode returns a random one of holders, or a random storage node if
// there are none.
func pickFlipNode(holders []int, rng *rand.Rand) int {
	if len(holders) == 0 {
		return rng.IntN(NumStorage)
	}
	return holders[rng.IntN(len(holders))]
}

// flipOrder returns the order in which FlipByte tries a node's chunks ids:
// the preferred ones never flipped before (on any node) first, then the
// others not preferred, each group shuffled. A preferred chunk is flipped
// at most once, so its other replicas stay sound and repair can always
// restore it: flipping every replica of a chunk would lose it, a harness
// artefact rather than a system fault.
func flipOrder(ids []string, preferred, flipped map[string]bool, rng *rand.Rand) []string {
	var first, rest []string
	for _, id := range ids {
		switch {
		case preferred[id] && !flipped[id]:
			first = append(first, id)
		case !preferred[id]:
			rest = append(rest, id)
		}
	}
	rng.Shuffle(len(first), func(a, b int) { first[a], first[b] = first[b], first[a] })
	rng.Shuffle(len(rest), func(a, b int) { rest[a], rest[b] = rest[b], rest[a] })
	return append(first, rest...)
}

// flipChunk flips one byte of chunk id's file, which must lie under dir,
// and returns its offset. Callers hold in.mu (for in.rng).
func (in *Injector) flipChunk(pathFor func(string) (string, error), dir, id string) (int64, error) {
	path, err := pathFor(id)
	if err != nil {
		return 0, err
	}
	if rel, err := filepath.Rel(dir, path); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return 0, fmt.Errorf("chunk file %s is not under %s", path, dir)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() == 0 {
		return 0, errors.New("empty chunk")
	}
	off := in.rng.Int64N(info.Size())
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, off); err != nil {
		return 0, err
	}
	b[0] ^= 0xFF
	if _, err := f.WriteAt(b, off); err != nil {
		return 0, err
	}
	return off, f.Sync()
}

// LeaderIndex returns the current metadata leader (see
// Cluster.LeaderIndex), or -1.
func (in *Injector) LeaderIndex() int {
	return in.c.LeaderIndex()
}

// actionFailure carries a Fatalf from an action's TB to underCluster.
type actionFailure struct{ err error }

// actionTB is the TB an action passes to testutil: Fatalf aborts the action
// with an error instead of failing the test, and Logf goes to the injector
// log, so both are safe off the test goroutine.
type actionTB struct {
	logf func(string, ...any)
}

func (a *actionTB) Helper() {}

func (a *actionTB) Fatalf(format string, args ...any) {
	panic(actionFailure{err: fmt.Errorf(format, args...)})
}

func (a *actionTB) Logf(format string, args ...any) { a.logf(format, args...) }

func (a *actionTB) TempDir() string {
	panic(actionFailure{err: errors.New("chaos: TempDir is not available in an injector action")})
}

func (a *actionTB) Cleanup(func()) {
	panic(actionFailure{err: errors.New("chaos: Cleanup is not available in an injector action")})
}
