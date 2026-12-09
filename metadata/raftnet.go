package metadata

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/hashicorp/raft"
)

var (
	errRaftNotTCP          = errors.New("raft advertise address is not a TCP address")
	errRaftNotAdvertisable = errors.New("raft bind address is not advertisable")
)

// StreamLayerWrapper wraps the raft transport's stream layer, for example
// to refuse dials and accepts while a test isolates the node. See
// WithRaftStreamLayer.
type StreamLayerWrapper func(raft.StreamLayer) raft.StreamLayer

// advertisedAddr is a TCP address kept exactly as configured, hostname and
// all. raft takes the transport's LocalAddr().String() as this node's
// address in every RPC it sends, so it is what raft.Leader() reports on
// the other nodes; the node registers itself in the FSM under the same
// configured string (NodeConfig.RaftAdvertiseAddr). Resolving a hostname
// here would make the two differ ("172.18.0.2:5001" against
// "metadata-1:5001"), and would also pin an IP that changes when a
// container restarts.
type advertisedAddr string

// Network implements net.Addr.
func (advertisedAddr) Network() string { return "tcp" }

// String implements net.Addr.
func (a advertisedAddr) String() string { return string(a) }

// tcpStreamLayer is a plain TCP raft.StreamLayer, equivalent to the one
// raft.NewTCPTransport builds, so the transport can be built over it (and
// over a wrapper of it) with raft.NewNetworkTransportWithConfig.
type tcpStreamLayer struct {
	advertise net.Addr
	listener  net.Listener
}

// newTCPStreamLayer listens on bindAddr. Addr reports advertise as given,
// or the bound address when advertise is empty. The advertised address
// must resolve to a TCP address with a specified IP, as
// raft.NewTCPTransport requires; it is checked, not replaced, by that
// resolution.
func newTCPStreamLayer(bindAddr, advertise string) (raft.StreamLayer, error) {
	if advertise != "" {
		if err := checkAdvertisable(advertise); err != nil {
			return nil, err
		}
	}
	lis, err := net.Listen("tcp", bindAddr)
	if err != nil {
		return nil, err
	}
	layer := &tcpStreamLayer{listener: lis}
	if advertise != "" {
		layer.advertise = advertisedAddr(advertise)
		return layer, nil
	}

	addr, ok := lis.Addr().(*net.TCPAddr)
	if !ok {
		_ = lis.Close()
		return nil, errRaftNotTCP
	}
	if addr.IP == nil || addr.IP.IsUnspecified() {
		_ = lis.Close()
		return nil, errRaftNotAdvertisable
	}
	return layer, nil
}

// checkAdvertisable reports whether addr resolves to a TCP address that
// other nodes could dial: one with a specified IP.
func checkAdvertisable(addr string) error {
	tcp, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return fmt.Errorf("resolve raft advertise address %q: %w", addr, err)
	}
	if tcp.IP == nil || tcp.IP.IsUnspecified() {
		return fmt.Errorf("%w: %q", errRaftNotAdvertisable, addr)
	}
	return nil
}

// Dial implements raft.StreamLayer.
func (l *tcpStreamLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(address), timeout)
}

// Accept implements net.Listener.
func (l *tcpStreamLayer) Accept() (net.Conn, error) {
	return l.listener.Accept()
}

// Close implements net.Listener.
func (l *tcpStreamLayer) Close() error {
	return l.listener.Close()
}

// Addr implements net.Listener: the advertise address when set, otherwise
// the bound one.
func (l *tcpStreamLayer) Addr() net.Addr {
	if l.advertise != nil {
		return l.advertise
	}
	return l.listener.Addr()
}
