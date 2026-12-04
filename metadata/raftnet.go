package metadata

import (
	"errors"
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

// tcpStreamLayer is a plain TCP raft.StreamLayer, equivalent to the one
// raft.NewTCPTransport builds, so the transport can be built over it (and
// over a wrapper of it) with raft.NewNetworkTransportWithConfig.
type tcpStreamLayer struct {
	advertise net.Addr
	listener  net.Listener
}

// newTCPStreamLayer listens on bindAddr. Addr reports advertise, or the
// bound address when advertise is nil; it must be a TCP address with a
// specified IP, as raft.NewTCPTransport requires.
func newTCPStreamLayer(bindAddr string, advertise net.Addr) (raft.StreamLayer, error) {
	lis, err := net.Listen("tcp", bindAddr)
	if err != nil {
		return nil, err
	}
	layer := &tcpStreamLayer{advertise: advertise, listener: lis}

	addr, ok := layer.Addr().(*net.TCPAddr)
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
