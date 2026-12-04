package server

import (
	"fmt"
	"net"
	"time"

	pb "github.com/satyam709/distributed-fs/gen/proto/metadata/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

// NewGRPCServer builds the metadata gRPC server with its services
// registered; extra options are applied after its own.
func NewGRPCServer(deps *HandlerDeps, extra ...grpc.ServerOption) *grpc.Server {
	opts := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     5 * time.Minute,
			MaxConnectionAge:      30 * time.Minute,
			MaxConnectionAgeGrace: 5 * time.Minute,
			Time:                  30 * time.Second,
			Timeout:               10 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	}
	grpcServer := grpc.NewServer(append(opts, extra...)...)
	handler := NewMetadataServiceHandler(deps)
	pb.RegisterMetadataServiceServer(grpcServer, handler)
	pb.RegisterAdminServiceServer(grpcServer, NewAdminServiceHandler(deps))
	return grpcServer
}

func StartGRPCServer(addr string, deps *HandlerDeps) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}

	grpcServer := NewGRPCServer(deps)
	return grpcServer.Serve(lis)
}
