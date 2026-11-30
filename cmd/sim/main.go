package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync/atomic"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/tlsconf"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

var connected, received atomic.Int64

// End-to-end latency in 1ms buckets; the last bucket holds everything >= 1s.
var latency [1001]atomic.Int64

var creds credentials.TransportCredentials

func main() {
	target := flag.String("lb", "localhost:7080", "load balancer address")
	n := flag.Int("devices", 10, "number of simulated devices")
	certs := flag.String("certs", "certs", "directory with ca.crt, relay.crt, relay.key")
	flag.Parse()
	tlsCfg, err := tlsconf.Load(*certs)
	if err != nil {
		slog.Error("load certs", "err", err)
		os.Exit(1)
	}
	creds = credentials.NewTLS(tlsCfg)

	for i := range *n {
		if i%100 == 0 {
			time.Sleep(20 * time.Millisecond) // ramp up instead of a SYN flood
		}
		go run(*target, fmt.Sprintf("device-%d", i))
	}

	for range time.Tick(5 * time.Second) {
		slog.Info("stats", "connected", connected.Load(), "received", received.Load(),
			"p50_ms", percentile(0.50), "p99_ms", percentile(0.99))
	}
}

func percentile(p float64) int {
	var total int64
	for i := range latency {
		total += latency[i].Load()
	}
	want := int64(float64(total) * p)
	var seen int64
	for i := range latency {
		if seen += latency[i].Load(); seen > want {
			return i
		}
	}
	return 0
}

// Each device gets its own TCP connection, like a real phone.
func run(target, id string) {
	conn, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(creds),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
	)
	if err != nil {
		slog.Error("dial", "device", id, "err", err)
		return
	}
	defer conn.Close()
	client := relayv1.NewGatewayClient(conn)

	backoff := time.Second
	for {
		start := time.Now()
		err := stream(client, id)
		if time.Since(start) > 10*time.Second {
			backoff = time.Second // the last stream was healthy, so start over
		}
		// Jitter spreads a mass reconnect out instead of hitting the lb all at once.
		wait := backoff/2 + rand.N(backoff/2)
		slog.Debug("stream ended, reconnecting", "device", id, "err", err, "in", wait)
		time.Sleep(wait)
		backoff = min(backoff*2, 30*time.Second)
	}
}

func stream(client relayv1.GatewayClient, id string) error {
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-device-id", id)
	s, err := client.Connect(ctx)
	if err != nil {
		return err
	}
	if err := s.Send(&relayv1.DeviceFrame{Frame: &relayv1.DeviceFrame_Hello{Hello: &relayv1.Hello{DeviceId: id}}}); err != nil {
		return err
	}
	connected.Add(1)
	defer connected.Add(-1)

	for {
		f, err := s.Recv()
		if err != nil {
			return err
		}
		n := f.GetNotification()
		if n == nil {
			continue
		}
		received.Add(1)
		ms := time.Now().UnixMilli() - n.SentAtUnixMs
		latency[min(max(ms, 0), 1000)].Add(1)
		slog.Debug("notification", "device", id, "title", n.Title, "latency_ms", ms)
		if err := s.Send(&relayv1.DeviceFrame{Frame: &relayv1.DeviceFrame_Ack{Ack: &relayv1.Ack{MessageId: n.MessageId}}}); err != nil {
			return err
		}
	}
}
