package console

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/logging"
)

const (
	// subscriberBuffer is how many events a subscriber may fall behind
	// before it is dropped.
	subscriberBuffer = 64
	// pollRepairsLimit is how many of the most recently updated repair
	// jobs each poll fetches.
	pollRepairsLimit = 200
	// ssePingInterval is how often an idle SSE stream gets a comment, so
	// proxies and the browser keep the connection open.
	ssePingInterval = 15 * time.Second
)

// Hub polls the backend, diffs successive snapshots into events and fans
// the events out to subscribers. A poll whose snapshot differs from the
// previous one also publishes the whole snapshot as an EventCluster event,
// after its diff events. Publishing never blocks: a subscriber whose buffer
// is full is dropped and its channel closed.
type Hub struct {
	backend  Backend
	interval time.Duration
	logger   *logging.CLogger

	mu          sync.Mutex
	snap        *Snapshot
	unavailable bool
	stopped     bool
	subs        map[*subscriber]struct{}
}

type subscriber struct {
	ch chan Event
}

// NewHub returns a Hub that polls b every interval once Run is called.
func NewHub(b Backend, interval time.Duration, logger *logging.CLogger) *Hub {
	return &Hub{
		backend:  b,
		interval: interval,
		logger:   logger.With(slog.String("component", "console-hub")),
		subs:     make(map[*subscriber]struct{}),
	}
}

// Run polls immediately and then every interval until ctx is done. When it
// returns it closes every subscriber channel, which ends the open SSE
// streams; later subscribers get a closed channel.
func (h *Hub) Run(ctx context.Context) {
	defer h.stop()
	t := time.NewTicker(h.interval)
	defer t.Stop()
	for {
		h.poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Subscribe returns the latest snapshot (nil before the first successful
// poll) and a channel of the events after it. cancel unsubscribes and
// closes the channel; it is safe to call more than once. The channel is
// also closed if the subscriber falls subscriberBuffer events behind, or
// when Run returns.
func (h *Hub) Subscribe() (snapshot *Snapshot, ch <-chan Event, cancel func()) {
	snapshot, _, ch, cancel = h.subscribe()
	return snapshot, ch, cancel
}

// subscribe is Subscribe that also reports whether the backend was
// reachable at the last poll, read under the same lock as the snapshot.
func (h *Hub) subscribe() (snapshot *Snapshot, available bool, ch <-chan Event, cancel func()) {
	s := &subscriber{ch: make(chan Event, subscriberBuffer)}
	h.mu.Lock()
	if h.stopped {
		close(s.ch)
	} else {
		h.subs[s] = struct{}{}
	}
	snapshot = h.snap
	available = !h.unavailable
	h.mu.Unlock()
	return snapshot, available, s.ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.removeLocked(s)
	}
}

func (h *Hub) stop() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stopped = true
	for s := range h.subs {
		h.removeLocked(s)
	}
}

// poll fetches one snapshot and publishes what changed since the last one.
// A failure is published once as backend_unavailable and the next success
// as backend_recovered; the last good snapshot is kept meanwhile, so the
// events after a recovery cover everything that changed during the outage.
func (h *Hub) poll(ctx context.Context) {
	next, err := h.fetch(ctx)
	if ctx.Err() != nil {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now().UnixMilli()
	if err != nil {
		if !h.unavailable {
			h.unavailable = true
			h.logger.Warn("metadata backend unavailable", slog.Any("error", err))
			h.publishLocked(Event{Type: EventBackendUnavailable, At: now, Data: map[string]any{}})
		}
		return
	}
	if h.unavailable {
		h.unavailable = false
		h.logger.Info("metadata backend recovered")
		h.publishLocked(Event{Type: EventBackendRecovered, At: now, Data: map[string]any{}})
	}
	for _, ev := range Diff(h.snap, next) {
		h.publishLocked(ev)
	}
	if !sameSnapshot(h.snap, next) {
		h.publishLocked(Event{Type: EventCluster, At: now, snapshot: next})
	}
	h.snap = next
}

// sameSnapshot reports whether prev and next hold the same state, ignoring
// when each was generated. A nil prev differs from any next.
func sameSnapshot(prev, next *Snapshot) bool {
	if prev == nil || !slices.EqualFunc(prev.Repairs, next.Repairs, func(a, b *pb_meta.RepairJobInfo) bool {
		return proto.Equal(a, b)
	}) {
		return false
	}
	// next is not shared until the caller stores it, so its timestamp may
	// be borrowed for the comparison; prev is shared and left untouched.
	gen := next.Cluster.GetGeneratedAtUnixMs()
	if next.Cluster != nil {
		next.Cluster.GeneratedAtUnixMs = prev.Cluster.GetGeneratedAtUnixMs()
		defer func() { next.Cluster.GeneratedAtUnixMs = gen }()
	}
	return proto.Equal(prev.Cluster, next.Cluster)
}

func (h *Hub) fetch(ctx context.Context) (*Snapshot, error) {
	cs, err := h.backend.ClusterStatus(ctx)
	if err != nil {
		return nil, fmt.Errorf("cluster status: %w", err)
	}
	rj, err := h.backend.ListRepairJobs(ctx, "", pollRepairsLimit)
	if err != nil {
		return nil, fmt.Errorf("list repair jobs: %w", err)
	}
	return &Snapshot{Cluster: cs, Repairs: rj.GetJobs()}, nil
}

func (h *Hub) publishLocked(ev Event) {
	for s := range h.subs {
		select {
		case s.ch <- ev:
		default:
			h.logger.Warn("dropping slow event subscriber", slog.Int("buffered", len(s.ch)))
			h.removeLocked(s)
		}
	}
}

func (h *Hub) removeLocked(s *subscriber) {
	if _, ok := h.subs[s]; ok {
		delete(h.subs, s)
		close(s.ch)
	}
}

// encodeSnapshot encodes s, which may be nil, as the data of a snapshot or
// cluster frame: {"cluster": ..., "repairs": [...], "backend_available":
// ...}, each proto in the API's protojson form. cluster is null before the
// first successful poll.
func encodeSnapshot(s *Snapshot, available bool) ([]byte, error) {
	if s == nil {
		s = &Snapshot{}
	}
	out := struct {
		Cluster          json.RawMessage   `json:"cluster"`
		Repairs          []json.RawMessage `json:"repairs"`
		BackendAvailable bool              `json:"backend_available"`
	}{Cluster: json.RawMessage("null"), Repairs: make([]json.RawMessage, 0, len(s.Repairs)), BackendAvailable: available}
	if s.Cluster != nil {
		b, err := jsonOpts.Marshal(s.Cluster)
		if err != nil {
			return nil, err
		}
		out.Cluster = b
	}
	for _, j := range s.Repairs {
		b, err := jsonOpts.Marshal(j)
		if err != nil {
			return nil, err
		}
		out.Repairs = append(out.Repairs, b)
	}
	return json.Marshal(out)
}

// handleEvents streams the hub as server-sent events: a snapshot frame,
// then one frame per event, with a ping comment every ssePingInterval. A
// cluster event is written as a frame named cluster whose data is encoded
// like the snapshot frame's; its backend_available is always true, as only
// a successful poll publishes one. The
// response ends when the client goes away or the hub drops the subscriber;
// EventSource then reconnects and gets a fresh snapshot.
func (h *Hub) handleEvents(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	snap, available, ch, cancel := h.subscribe()
	defer cancel()
	first, err := encodeSnapshot(snap, available)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "encode snapshot: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if !writeFrame(w, rc, "snapshot", first) {
		return
	}

	ping := time.NewTicker(ssePingInterval)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			var data []byte
			var err error
			if ev.Type == EventCluster {
				data, err = encodeSnapshot(ev.snapshot, true)
			} else {
				data, err = json.Marshal(ev)
			}
			if err != nil {
				h.logger.Error("encode event", err, slog.String("type", ev.Type))
				continue
			}
			if !writeFrame(w, rc, ev.Type, data) {
				return
			}
		case <-ping.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil || rc.Flush() != nil {
				return
			}
		}
	}
}

// writeFrame writes one SSE frame and flushes it. data must be one line,
// which JSON from encoding/json always is.
func writeFrame(w http.ResponseWriter, rc *http.ResponseController, event string, data []byte) bool {
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data); err != nil {
		return false
	}
	return rc.Flush() == nil
}
