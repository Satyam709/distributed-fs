// Package pipeline implements the storage side of the WriteChunk protocol:
// the pipeline stage that writes a chunk locally while forwarding it down
// the chain, and the registry of per-chunk generation claims. The protocol
// rules are documented in proto/storage/v1/storage.proto.
package pipeline

import (
	"context"
	"errors"
	"sync"
)

// ErrStaleGeneration is returned by Acquire when the chunk is claimed by an
// equal or newer generation.
var ErrStaleGeneration = errors.New("pipeline: a write of an equal or newer generation is in progress")

// Registry holds at most one live write claim per chunk. A newer
// generation supersedes an older claim; an equal or older one is refused.
type Registry struct {
	mu     sync.Mutex
	claims map[string]*claim
}

type claim struct {
	gen      uint64
	cancel   context.CancelFunc
	released chan struct{} // closed by the claim's release
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{claims: make(map[string]*claim)}
}

// Acquire claims chunkID for generation gen.
//
// A live claim with a lower generation is superseded: its context is
// cancelled and Acquire waits until it is released, or until ctx ends. A
// live claim with an equal or higher generation makes Acquire fail with
// ErrStaleGeneration.
//
// The returned context derives from ctx and is also cancelled when a newer
// generation supersedes the claim. The returned func releases the claim; it
// is idempotent, and must be called once the claim's work is cleaned up.
func (r *Registry) Acquire(ctx context.Context, chunkID string, gen uint64) (context.Context, func(), error) {
	r.mu.Lock()
	for {
		old, ok := r.claims[chunkID]
		if !ok {
			break
		}
		if old.gen >= gen {
			r.mu.Unlock()
			return nil, nil, ErrStaleGeneration
		}
		old.cancel()
		r.mu.Unlock()
		select {
		case <-old.released:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
		// Another Acquire may have claimed the chunk meanwhile: look again.
		r.mu.Lock()
	}

	cctx, cancel := context.WithCancel(ctx)
	c := &claim{gen: gen, cancel: cancel, released: make(chan struct{})}
	r.claims[chunkID] = c
	r.mu.Unlock()

	release := sync.OnceFunc(func() {
		r.mu.Lock()
		if r.claims[chunkID] == c {
			delete(r.claims, chunkID)
		}
		r.mu.Unlock()
		cancel()
		close(c.released)
	})
	return cctx, release, nil
}

// Len returns the number of live claims.
func (r *Registry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.claims)
}
