package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"sync"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/queue"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func main() {
	brokers := flag.String("kafka", "localhost:9092", "kafka broker")
	target := flag.String("gateway", "localhost:7002", "gateway address")
	flag.Parse()

	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		slog.Error("dial gateway", "err", err)
		os.Exit(1)
	}
	defer conn.Close()
	gw := relayv1.NewGatewayClient(conn)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(*brokers),
		kgo.ConsumerGroup("workers"),
		kgo.ConsumeTopics(queue.Topic),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		slog.Error("kafka client", "err", err)
		os.Exit(1)
	}
	defer cl.Close()

	ctx := context.Background()
	slog.Info("worker started", "gateway", *target)
	for {
		fetches := cl.PollFetches(ctx)
		fetches.EachError(func(topic string, p int32, err error) {
			slog.Error("fetch", "partition", p, "err", err)
		})

		// Partitions run in parallel; records within one stay in order.
		var wg sync.WaitGroup
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Go(func() {
				for _, r := range p.Records {
					deliver(ctx, gw, r)
				}
			})
		})
		wg.Wait()

		// Commit only after delivery, so a crash replays instead of losing messages.
		if err := cl.CommitUncommittedOffsets(ctx); err != nil {
			slog.Error("commit", "err", err)
		}
	}
}

func deliver(ctx context.Context, gw relayv1.GatewayClient, r *kgo.Record) {
	var req relayv1.DeliverRequest
	if err := proto.Unmarshal(r.Value, &req); err != nil {
		slog.Error("bad record, skipping", "offset", r.Offset, "err", err)
		return
	}

	for backoff := 100 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		res, err := gw.Deliver(ctx, &req)
		if err == nil {
			// shortcut: offline messages are dropped, add the offline inbox in slice 3
			slog.Info("delivered", "device", req.DeviceId, "message", req.Notification.GetMessageId(), "status", res.Status)
			return
		}
		slog.Warn("gateway unavailable, retrying", "device", req.DeviceId, "err", err, "in", backoff)
		time.Sleep(backoff)
	}
}
