//go:build chaos || integration

package chaos

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/metadata/fsm"
	"github.com/stretchr/testify/require"
)

// TestRepair_SourceRestartLosesDispatchedJob is the regression test for a
// chunk left under-replicated past the convergence deadline (chaos
// kill-storage, seed 4): a repair job was dispatched to its source node,
// the node was killed before it reported and restarted within the dead
// timeout. The restarted node has lost its in-memory repair queue, yet as
// it never turned dead it stayed a valid source, so the job stayed
// in-progress, blocking any other repair of the chunk, until the job
// timeout (2 min by default) reclaimed it.
//
// Here the copy is held in flight by a slow link on the possible sources,
// the source is killed as soon as the job is dispatched and restarted a
// second later, and the chunk must be back at RF well before the job
// timeout.
func TestRepair_SourceRestartLosesDispatchedJob(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a cluster")
	}
	const seed = 13
	ctx := context.Background()
	c := StartCluster(t, seed)
	iv := NewInvariants(t, c, seed)
	require.NoError(t, waitReady(ctx, iv.admin))

	cl, err := NewSDKClient(ctx, c.NewClient(t), c.MetaAddrs())
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	fileID, err := cl.Put(ctx, Name(seed, 0, 0), make([]byte, ChunkSize/2))
	require.NoError(t, err)
	recs, err := c.LeaderFSM().GetFileChunks(fileID)
	require.NoError(t, err)
	require.Len(t, recs, 1)
	chunkID := recs[0].ChunkID
	var holders []int
	for i := range NumStorage {
		if c.Store(i).Exists(chunkID) {
			holders = append(holders, i)
		}
	}
	require.Len(t, holders, ReplicationFactor)

	in := NewInjector(c, rand.New(rand.NewPCG(seed, 0x5eed)), t.Logf)
	// The two remaining holders are the possible sources: slow their calls
	// (heartbeats still fit their 2 s timeout) so a dispatched copy stays
	// in flight long enough to be cut off.
	sources := holders[1:]
	for _, i := range sources {
		require.NoError(t, in.SlowLink(storageKind, i, 1500*time.Millisecond))
	}
	require.NoError(t, in.KillStorage(holders[0]), "the chunk drops below RF once this node is dead")

	index := map[string]int{}
	for i := range NumStorage {
		index[c.StorageNodeID(i)] = i
	}
	var job fsm.RepairJob
	require.Eventually(t, func() bool {
		f := c.LeaderFSM()
		if f == nil {
			return false
		}
		for _, j := range f.ActiveRepairJobs(chunkID) {
			if j.Status == fsm.RepairStatusInProgress {
				job = j
				return true
			}
		}
		return false
	}, 30*time.Second, 20*time.Millisecond, "a repair job is dispatched")
	src := index[job.SourceNodeID]
	t.Logf("job %s dispatched to %s (target %s): killing the source", job.JobID, job.SourceNodeID, job.TargetNodeID)
	require.NoError(t, in.KillStorage(src))
	time.Sleep(time.Second) // within the dead timeout (3 s)
	require.NoError(t, in.RestartStorage(src))
	for _, i := range sources {
		require.NoError(t, in.SlowLink(storageKind, i, 0))
	}

	// The job timeout is 2 min; repair must not wait for it.
	require.Eventually(t, func() bool {
		f := c.LeaderFSM()
		if f == nil {
			return false
		}
		v, err := f.ReplicaView(chunkID)
		return err == nil && v.Durable >= ReplicationFactor
	}, 20*time.Second, 200*time.Millisecond, "the chunk is not back at RF; repair jobs: %v", activeJobs{c, chunkID})
}

// activeJobs renders the leader's active repair jobs of a chunk for a
// failure message, reading them only when the message is formatted, that
// is when the check failed, not when the check starts.
type activeJobs struct {
	c       *Cluster
	chunkID string
}

func (a activeJobs) String() string {
	var jobs []fsm.RepairJob
	if f := a.c.LeaderFSM(); f != nil {
		jobs = f.ActiveRepairJobs(a.chunkID)
	}
	return fmt.Sprintf("%+v", jobs)
}
