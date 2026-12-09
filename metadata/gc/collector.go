// Package gc garbage-collects abandoned uploads on the Raft leader.
//
// A file that stays in the creating state with no upload activity (its
// creation, or a chunk commit) for longer than the upload lease was
// abandoned by its client. The Collector deletes it with a CmdDeleteFile
// conditional on the file still being creating, which frees its name, drops
// its uncommitted chunks at once and marks its committed ones deleting. Deleting chunks are then removed from storage
// nodes through their heartbeats (see fsm.MetadataFSM.DeletionsForNode) and
// purged from the FSM once every replica is evicted.
package gc

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/satyam709/distributed-fs/internal/logging"
	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/satyam709/distributed-fs/metadata/watcher"
)

// Config holds the Collector's timing.
type Config struct {
	// UploadLeaseTTL is how long an upload (a file in the creating state)
	// may stay idle, with no chunk committed, before it is considered
	// abandoned.
	UploadLeaseTTL time.Duration
	// Interval is the collection period. Must be positive.
	Interval time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
}

// Collector deletes uploads whose lease expired. It acts only while this
// node is the Raft leader and keeps no state of its own, so a new leader
// simply carries on. It is safe for concurrent use.
type Collector struct {
	fsm      *fsm.MetadataFSM
	proposer watcher.Proposer
	cfg      Config
	logger   *logging.CLogger

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewCollector constructs a Collector. Call Start to run its loop.
func NewCollector(f *fsm.MetadataFSM, p watcher.Proposer, cfg Config) *Collector {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Collector{
		fsm:      f,
		proposer: p,
		cfg:      cfg,
		logger:   logging.NewCLogger().With("component", "GarbageCollector"),
	}
}

// Start launches the collection loop. It runs until ctx is cancelled or
// Stop is called.
func (c *Collector) Start(ctx context.Context) {
	ctx, c.cancel = context.WithCancel(ctx)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(c.cfg.Interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				c.tick(ctx)
			}
		}
	}()
}

// Stop ends the loop and waits for an in-flight collection to finish. It
// is safe to call more than once, and without Start.
func (c *Collector) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
}

// Tick runs one collection round. It is exported for tests.
func (c *Collector) Tick() {
	c.tick(context.Background())
}

// tick proposes CmdDeleteFile for every upload idle for more than
// UploadLeaseTTL. It stops early on shutdown or loss of leadership.
func (c *Collector) tick(ctx context.Context) {
	if !c.proposer.IsLeader() {
		return
	}
	now := c.cfg.Now()
	for _, fileID := range c.fsm.ExpiredUploads(now.Add(-c.cfg.UploadLeaseTTL)) {
		if ctx.Err() != nil || !c.proposer.IsLeader() {
			return
		}
		c.logger.Info("deleting abandoned upload", "fileID", fileID, "leaseTTL", c.cfg.UploadLeaseTTL)
		// ErrFileNotFound means the file was deleted meanwhile.
		if err := c.deleteFile(fileID, now); err != nil && !errors.Is(err, fsm.ErrFileNotFound) {
			c.logger.Warn("failed to delete abandoned upload", "fileID", fileID, "err", err)
		}
	}
}

// deleteFile deletes fileID if it is still being uploaded: a commit applied
// since ExpiredUploads was read wins over the collection.
func (c *Collector) deleteFile(fileID string, now time.Time) error {
	payload, err := json.Marshal(fsm.CommandDeleteFile{FileID: fileID, UpdatedAt: now, OnlyIfCreating: true})
	if err != nil {
		return err
	}
	return c.proposer.Propose(fsm.MetadataCommand{Type: fsm.CmdDeleteFile, Payload: payload})
}
