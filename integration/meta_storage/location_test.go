//go:build integration

package meta_storage

import (
	"testing"
	"time"

	"github.com/satyam709/distributed-fs/integration/testutil"
	"github.com/satyam709/distributed-fs/internal/topology"
	"github.com/satyam709/distributed-fs/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLocation_RegisteredNodeCarriesLocation starts a cluster whose
// metadata node and first storage node have locations, and checks that
// their registrations carried them into the FSM. The second storage node
// has none and stays unplaced.
func TestLocation_RegisteredNodeCarriesLocation(t *testing.T) {
	geo, err := topology.ParseGeo("12.5,77.5")
	require.NoError(t, err)
	loc := topology.Location{Zone: "blr", Geo: geo}
	metaLoc := topology.Location{Zone: "del", Region: "in-north", Geo: &topology.Geo{Lat: 28.61, Lon: 77.21}}

	cfg := testutil.BuildMetaConfig("meta-location-1", testutil.NextRaftAddr(), t.TempDir(), true, 2,
		time.Second, 3*time.Second, 200*time.Millisecond,
		func(c *metadata.NodeConfig) { c.Location = metaLoc })
	c := testutil.StartTestClusterWith(t, 2, cfg,
		testutil.ForStorageNode(0, testutil.WithStorageLocation(loc)))
	t.Cleanup(c.Shutdown)

	fsm := c.MetaApp.FSM
	require.Eventually(t, func() bool {
		_, err0 := fsm.GetNode(c.NodeID(0))
		_, err1 := fsm.GetNode(c.NodeID(1))
		_, errM := fsm.GetMetadataNodeByRaftAddr(c.MetaApp.Config.RaftAdvertiseAddr())
		return err0 == nil && err1 == nil && errM == nil
	}, 10*time.Second, 50*time.Millisecond, "every node must register")

	n0, err := fsm.GetNode(c.NodeID(0))
	require.NoError(t, err)
	assert.Equal(t, "blr", n0.Zone)
	assert.Empty(t, n0.Region)
	require.NotNil(t, n0.Geo)
	assert.Equal(t, topology.Geo{Lat: 12.5, Lon: 77.5}, *n0.Geo)

	n1, err := fsm.GetNode(c.NodeID(1))
	require.NoError(t, err)
	assert.Empty(t, n1.Zone)
	assert.Nil(t, n1.Geo, "a node without geo stays unplaced")

	m, err := fsm.GetMetadataNodeByRaftAddr(c.MetaApp.Config.RaftAdvertiseAddr())
	require.NoError(t, err)
	assert.Equal(t, "del", m.Zone)
	assert.Equal(t, "in-north", m.Region)
	assert.Equal(t, metaLoc.Geo, m.Geo)
}
