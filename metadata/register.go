package metadata

import (
	"context"
	"net"
	"time"

	"github.com/hashicorp/raft"
	pb_meta "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"github.com/satyam709/distributed-fs/internal/leaderclient"
	"github.com/satyam709/distributed-fs/internal/retry"
)

const (
	// registerPollInterval is how often the follower registration loop
	// checks for a leader change.
	registerPollInterval = time.Second
	// registerBackoffBase and registerBackoffMax bound the wait between
	// failed registration attempts.
	registerBackoffBase = 500 * time.Millisecond
	registerBackoffMax  = 30 * time.Second
	// registerRPCTimeout bounds one registration attempt, redirects and
	// leaderclient's own retries included.
	registerRPCTimeout = 10 * time.Second
)

// registerWithLeaders keeps this node's MetadataNodeEntry (addresses and
// location) registered while it is a follower: whenever it sees a new
// leader that is not itself, it calls RegisterMetadataNode on that leader,
// retrying with backoff until the call succeeds. A leader registers itself
// directly (onLeadershipGained). It runs until ctx ends and never blocks
// startup.
//
// The calls go through leaderclient seeded with this node's own gRPC
// server, which redirects them to the leader.
func (a *MetadataApp) registerWithLeaders(ctx context.Context) {
	rp := retry.Policy{MaxAttempts: 3, Base: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
	lc, err := leaderclient.New(ctx, []string{a.selfDialAddr()}, rp, a.grpcDialOpts...)
	if err != nil {
		a.logger.Error("follower registration disabled: cannot build leader client", err)
		return
	}
	defer func() { _ = lc.Close() }()
	client := pb_meta.NewMetadataServiceClient(lc)

	var registeredWith raft.ServerID
	backoff := registerBackoffBase
	for {
		wait := registerPollInterval
		_, leader := a.raft.LeaderWithID()
		switch {
		case leader == "" || leader == registeredWith:
		case leader == raft.ServerID(a.Config.NodeID):
			registeredWith = leader
		default:
			if err := a.registerWith(ctx, client); err != nil {
				if ctx.Err() != nil {
					return
				}
				a.logger.Warn("registering with the metadata leader failed; retrying",
					"leader", leader, "retryIn", backoff, "err", err)
				wait = backoff
				backoff = min(2*backoff, registerBackoffMax)
				break
			}
			a.logger.Info("registered with the metadata leader", "leader", leader)
			registeredWith = leader
			backoff = registerBackoffBase
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// registerWith sends this node's entry to the leader.
func (a *MetadataApp) registerWith(ctx context.Context, client pb_meta.MetadataServiceClient) error {
	ctx, cancel := context.WithTimeout(ctx, registerRPCTimeout)
	defer cancel()
	_, err := client.RegisterMetadataNode(ctx, &pb_meta.RegisterMetadataNodeRequest{
		NodeId:   a.Config.NodeID,
		RaftAddr: a.Config.RaftAdvertiseAddr(),
		GrpcAddr: a.AdvertisedGRPCAddr(),
		Location: a.Config.Location.ToProto(),
	})
	return err
}

// selfDialAddr is an address this process can dial its own gRPC server
// on: the bound address, with an unspecified host replaced by loopback.
func (a *MetadataApp) selfDialAddr() string {
	addr := a.BoundGRPCAddr()
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		return net.JoinHostPort("127.0.0.1", port)
	}
	return addr
}
