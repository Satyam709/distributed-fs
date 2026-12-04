package console

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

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
// the events out to subscribers. Publishing never blocks: a subscriber
// whose buffer is full is dropped and its channel closed.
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
	s := &subscriber{ch: make(chan Event, subscriberBuffer)}
	h.mu.Lock()
	if h.stopped {
		close(s.ch)
	} else {
		h.subs[s] = struct{}{}
	}
	snapshot = h.snap
	h.mu.Unlock()
	return snapshot, s.ch, func() {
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
	h.snap = next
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

// MarshalJSON encodes the snapshot as {"cluster": ..., "repairs": [...]},
// each proto in the API's protojson form. cluster is null before the first
// successful poll.
func (s *Snapshot) MarshalJSON() ([]byte, error) {
	out := struct {
		Cluster json.RawMessage   `json:"cluster"`
		Repairs []json.RawMessage `json:"repairs"`
	}{Cluster: json.RawMessage("null"), Repairs: make([]json.RawMessage, 0, len(s.Repairs))}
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
// then one frame per event, with a ping comment every ssePingInterval. The
// response ends when the client goes away or the hub drops the subscriber;
// EventSource then reconnects and gets a fresh snapshot.
func (h *Hub) handleEvents(w http.ResponseWriter, r *http.Request) {
	rc := http.NewResponseController(w)
	snap, ch, cancel := h.Subscribe()
	defer cancel()
	if snap == nil {
		snap = &Snapshot{}
	}
	first, err := json.Marshal(snap)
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
			data, err := json.Marshal(ev)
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
