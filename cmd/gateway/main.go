package main

import (
	"flag"
	"log/slog"
	"net"
	"os"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

func main() {
	addr := flag.String("addr", ":7002", "listen address")
	flag.Parse()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}

	gw := gateway.New()
	srv := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	relayv1.RegisterGatewayServer(srv, gw)

	go func() {
		for range time.Tick(5 * time.Second) {
			slog.Info("stats", "connected", gw.Connected())
		}
	}()

	slog.Info("gateway listening", "addr", *addr)
	if err := srv.Serve(lis); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
}
