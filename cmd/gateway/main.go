package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/gateway"
	"github.com/iviraa/relay/internal/inbox"
	"github.com/iviraa/relay/internal/telemetry"
	"github.com/iviraa/relay/internal/tlsconf"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
)

func main() {
	addr := flag.String("addr", ":7002", "listen address")
	drainWait := flag.Duration("drain-wait", 3*time.Second, "time for the lb to see NOT_SERVING before streams close")
	db := flag.String("db", "postgres://relay:relay@localhost:5434/relay", "postgres url for the offline inbox")
	metrics := flag.String("metrics", ":9102", "prometheus metrics address")
	certs := flag.String("certs", "certs", "directory with ca.crt, relay.crt, relay.key")
	flag.Parse()
	shutdown, err := telemetry.Start(context.Background(), "gateway")
	if err != nil {
		slog.Error("tracing", "err", err)
		os.Exit(1)
	}
	defer shutdown(context.Background())

	tlsCfg, err := tlsconf.Load(*certs)
	if err != nil {
		slog.Error("load certs", "err", err)
		os.Exit(1)
	}

	in, err := inbox.Open(context.Background(), *db)
	if err != nil {
		slog.Error("open inbox", "err", err)
		os.Exit(1)
	}
	defer in.Close()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}

	gw := gateway.New(in)
	hs := health.NewServer()
	srv := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(tlsCfg)),
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(telemetry.SkipStreams))),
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

	prometheus.MustRegister(prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{Name: "relay_gateway_connected_devices", Help: "Open device streams on this gateway."},
		func() float64 { return float64(gw.Connected()) },
	))
	go http.ListenAndServe(*metrics, promhttp.Handler())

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
