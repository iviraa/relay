package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

var connected, received atomic.Int64

func main() {
	target := flag.String("lb", "localhost:7080", "load balancer address")
	n := flag.Int("devices", 10, "number of simulated devices")
	flag.Parse()

	for i := range *n {
		go run(*target, fmt.Sprintf("device-%d", i))
	}

	for range time.Tick(5 * time.Second) {
		slog.Info("stats", "connected", connected.Load(), "received", received.Load())
	}
}

// Each device gets its own TCP connection, like a real phone.
func run(target, id string) {
	conn, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
	)
	if err != nil {
		slog.Error("dial", "device", id, "err", err)
		return
	}
	defer conn.Close()
	client := relayv1.NewGatewayClient(conn)

	for backoff := time.Second; ; backoff = min(backoff*2, 30*time.Second) {
		if err := stream(client, id); err != nil {
			slog.Warn("stream ended, reconnecting", "device", id, "err", err, "in", backoff)
		}
		time.Sleep(backoff)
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
		slog.Info("notification", "device", id, "title", n.Title, "latency_ms", time.Now().UnixMilli()-n.SentAtUnixMs)
		if err := s.Send(&relayv1.DeviceFrame{Frame: &relayv1.DeviceFrame_Ack{Ack: &relayv1.Ack{MessageId: n.MessageId}}}); err != nil {
			return err
		}
	}
}
