package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type acquireResult struct {
	ctx     context.Context
	release func()
	err     error
}

func acquireAsync(r *Registry, ctx context.Context, id string, gen uint64) <-chan acquireResult {
	ch := make(chan acquireResult, 1)
	go func() {
		c, rel, err := r.Acquire(ctx, id, gen)
		ch <- acquireResult{c, rel, err}
	}()
	return ch
}

func TestRegistry_SupersedeWaitsForRelease(t *testing.T) {
	r := NewRegistry()
	ctx1, release1, err := r.Acquire(context.Background(), "chunk", 1)
	require.NoError(t, err)

	pending := acquireAsync(r, context.Background(), "chunk", 2)

	select {
	case <-ctx1.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("generation 1 was not cancelled by generation 2")
	}
	select {
	case <-pending:
		t.Fatal("generation 2 acquired before generation 1 released")
	default:
	}
	assert.Equal(t, 1, r.Len())

	release1()
	var got acquireResult
	select {
	case got = <-pending:
	case <-time.After(2 * time.Second):
		t.Fatal("generation 2 not acquired after generation 1 released")
	}
	require.NoError(t, got.err)
	assert.NoError(t, got.ctx.Err(), "the new claim is live")
	assert.Equal(t, 1, r.Len())

	got.release()
	assert.Equal(t, 0, r.Len())
	assert.Error(t, got.ctx.Err(), "release cancels the claim's context")
}

func TestRegistry_SupersedeWaitEndsWithCtx(t *testing.T) {
	r := NewRegistry()
	_, release1, err := r.Acquire(context.Background(), "chunk", 1)
	require.NoError(t, err)
	defer release1()

	ctx, cancel := context.WithCancel(context.Background())
	pending := acquireAsync(r, ctx, "chunk", 2)
	cancel()
	select {
	case got := <-pending:
		require.ErrorIs(t, got.err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("Acquire did not return when its ctx ended")
	}
	assert.Equal(t, 1, r.Len())
}

func TestRegistry_EqualGenerationStale(t *testing.T) {
	r := NewRegistry()
	ctx5, release5, err := r.Acquire(context.Background(), "chunk", 5)
	require.NoError(t, err)
	defer release5()

	for _, gen := range []uint64{5, 3} {
		_, _, err := r.Acquire(context.Background(), "chunk", gen)
		require.ErrorIs(t, err, ErrStaleGeneration, "generation %d", gen)
	}
	assert.NoError(t, ctx5.Err(), "a stale Acquire leaves the live claim alone")

	_, releaseOther, err := r.Acquire(context.Background(), "other", 1)
	require.NoError(t, err, "claims are per chunk")
	releaseOther()
	assert.Equal(t, 1, r.Len())
}

func TestRegistry_ReleaseIdempotent(t *testing.T) {
	r := NewRegistry()
	_, release1, err := r.Acquire(context.Background(), "chunk", 1)
	require.NoError(t, err)
	release1()
	release1()
	assert.Equal(t, 0, r.Len())

	_, release2, err := r.Acquire(context.Background(), "chunk", 2)
	require.NoError(t, err)
	release1()
	assert.Equal(t, 1, r.Len(), "a stale release must not drop a newer claim")
	release2()
	assert.Equal(t, 0, r.Len())
}
