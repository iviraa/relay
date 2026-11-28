package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/inbox"
	"github.com/iviraa/relay/internal/queue"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func main() {
	brokers := flag.String("kafka", "localhost:9092", "kafka broker")
	target := flag.String("lb", "localhost:7080", "load balancer address")
	db := flag.String("db", "postgres://relay:relay@localhost:5434/relay", "postgres url for the offline inbox")
	flag.Parse()

	in, err := inbox.Open(context.Background(), *db)
	if err != nil {
		slog.Error("open inbox", "err", err)
		os.Exit(1)
	}
	defer in.Close()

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

	// A signal stops polling, but the batch in hand still finishes and commits,
	// and Close leaves the group so a restarted worker gets partitions right away.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	work := context.Background()

	slog.Info("worker started", "lb", *target)
	for ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		fetches.EachError(func(topic string, p int32, err error) {
			if !errors.Is(err, context.Canceled) {
				slog.Error("fetch", "partition", p, "err", err)
			}
		})

		// Partitions run in parallel; records within one stay in order.
		var wg sync.WaitGroup
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Go(func() {
				for _, r := range p.Records {
					deliver(work, gw, in, r)
				}
			})
		})
		wg.Wait()

		// Commit only after delivery, so a crash replays instead of losing messages.
		if err := cl.CommitUncommittedOffsets(work); err != nil {
			slog.Error("commit", "err", err)
		}
	}
	slog.Info("worker stopping")
}

func deliver(ctx context.Context, gw relayv1.GatewayClient, in *inbox.Inbox, r *kgo.Record) {
	var req relayv1.DeliverRequest
	if err := proto.Unmarshal(r.Value, &req); err != nil {
		slog.Error("bad record, skipping", "offset", r.Offset, "err", err)
		return
	}

	for backoff := 100 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		// The lb hashes on this header, so the call lands on the gateway holding the device.
		res, err := gw.Deliver(metadata.AppendToOutgoingContext(ctx, "x-device-id", req.DeviceId), &req)
		if err == nil && res.Status == relayv1.DeliverResponse_OFFLINE {
			err = in.Store(ctx, req.DeviceId, req.Notification)
		}
		if err == nil {
			slog.Info("delivered", "device", req.DeviceId, "message", req.Notification.GetMessageId(), "status", res.Status)
			return
		}
		slog.Warn("delivery failed, retrying", "device", req.DeviceId, "err", err, "in", backoff)
		time.Sleep(backoff)
	}
}
