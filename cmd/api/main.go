package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"log/slog"
	"net"
	"os"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/queue"
	"github.com/iviraa/relay/internal/telemetry"
	"github.com/iviraa/relay/internal/tlsconf"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type sender struct {
	relayv1.UnimplementedSenderServer
	kafka *kgo.Client
}

func (s *sender) Send(ctx context.Context, req *relayv1.SendRequest) (*relayv1.SendResponse, error) {
	if req.DeviceId == "" {
		return nil, status.Error(codes.InvalidArgument, "device_id is required")
	}

	id := make([]byte, 8)
	rand.Read(id)
	msg := &relayv1.DeliverRequest{
		DeviceId: req.DeviceId,
		Notification: &relayv1.Notification{
			MessageId:    hex.EncodeToString(id),
			Title:        req.Title,
			Body:         req.Body,
			SentAtUnixMs: time.Now().UnixMilli(),
		},
	}
	value, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}

	// Keyed by device so one device's messages stay ordered on one partition.
	rec := &kgo.Record{Topic: queue.Topic, Key: []byte(req.DeviceId), Value: value}
	otel.GetTextMapPropagator().Inject(ctx, telemetry.RecordCarrier{R: rec})
	if err := s.kafka.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return nil, status.Errorf(codes.Unavailable, "enqueue: %v", err)
	}
	return &relayv1.SendResponse{MessageId: msg.Notification.MessageId}, nil
}

func main() {
	addr := flag.String("addr", ":7001", "listen address")
	brokers := flag.String("kafka", "localhost:9092", "kafka broker")
	partitions := flag.Int("partitions", 6, "partitions for the notifications topic")
	certs := flag.String("certs", "certs", "directory with ca.crt, relay.crt, relay.key")
	flag.Parse()
	shutdown, err := telemetry.Start(context.Background(), "api")
	if err != nil {
		slog.Error("tracing", "err", err)
		os.Exit(1)
	}
	defer shutdown(context.Background())

	cl, err := kgo.NewClient(kgo.SeedBrokers(*brokers))
	if err != nil {
		slog.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := queue.EnsureTopic(ctx, cl, int32(*partitions)); err != nil {
		slog.Error("ensure topic", "err", err)
		os.Exit(1)
	}

	tlsCfg, err := tlsconf.Load(*certs)
	if err != nil {
		slog.Error("load certs", "err", err)
		os.Exit(1)
	}

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsCfg)), grpc.StatsHandler(otelgrpc.NewServerHandler()))
	relayv1.RegisterSenderServer(srv, &sender{kafka: cl})

	slog.Info("api listening", "addr", *addr)
	if err := srv.Serve(lis); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
}
