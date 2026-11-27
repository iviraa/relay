package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/gateway"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
)

func main() {
	addr := flag.String("addr", ":7002", "listen address")
	drainWait := flag.Duration("drain-wait", 3*time.Second, "time for the lb to see NOT_SERVING before streams close")
	flag.Parse()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}

	gw := gateway.New()
	hs := health.NewServer()
	srv := grpc.NewServer(
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	relayv1.RegisterGatewayServer(srv, gw)
	healthpb.RegisterHealthServer(srv, hs)

	go func() {
		for range time.Tick(5 * time.Second) {
			slog.Info("stats", "connected", gw.Connected())
		}
	}()

	go func() {
		slog.Info("gateway listening", "addr", *addr)
		if err := srv.Serve(lis); err != nil {
			slog.Error("serve", "err", err)
			os.Exit(1)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	// Fail health first so the lb stops routing here, then push devices off.
	slog.Info("draining", "connected", gw.Connected())
	hs.Shutdown()
	time.Sleep(*drainWait)
	gw.Drain()

	done := make(chan struct{})
	go func() { srv.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		srv.Stop()
	}
	slog.Info("stopped")
}
