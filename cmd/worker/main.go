package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/inbox"
	"github.com/iviraa/relay/internal/queue"
	"github.com/iviraa/relay/internal/telemetry"
	"github.com/iviraa/relay/internal/tlsconf"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

func main() {
	brokers := flag.String("kafka", "localhost:9092", "kafka broker")
	target := flag.String("lb", "localhost:7080", "load balancer address")
	db := flag.String("db", "postgres://relay:relay@localhost:5434/relay", "postgres url for the offline inbox")
	parallel := flag.Int("parallel", 256, "max devices delivered to at once")
	metrics := flag.String("metrics", ":9190", "prometheus metrics address")
	certs := flag.String("certs", "certs", "directory with ca.crt, relay.crt, relay.key")
	flag.Parse()
	go http.ListenAndServe(*metrics, promhttp.Handler())
	shutdown, err := telemetry.Start(context.Background(), "worker")
	if err != nil {
		slog.Error("tracing", "err", err)
		os.Exit(1)
	}
	defer shutdown(context.Background())

	in, err := inbox.Open(context.Background(), *db)
	if err != nil {
		slog.Error("open inbox", "err", err)
		os.Exit(1)
	}
	defer in.Close()

	tlsCfg, err := tlsconf.Load(*certs)
	if err != nil {
		slog.Error("load certs", "err", err)
		os.Exit(1)
	}

	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)), grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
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

		// Order only matters per device, so devices deliver in parallel
		// while each device's own messages stay in order.
		var wg sync.WaitGroup
		var aborted atomic.Bool
		sem := make(chan struct{}, *parallel)
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			byDevice := map[string][]*kgo.Record{}
			for _, r := range p.Records {
				byDevice[string(r.Key)] = append(byDevice[string(r.Key)], r)
			}
			for _, recs := range byDevice {
				sem <- struct{}{}
				wg.Go(func() {
					defer func() { <-sem }()
					for _, r := range recs {
						if !deliver(work, ctx, gw, in, r) {
							aborted.Store(true)
							return
						}
					}
				})
			}
		})
		wg.Wait()

		if aborted.Load() {
			slog.Warn("stopped mid-batch, leaving offsets uncommitted so the batch replays")
			break
		}
		// Commit only after delivery, so a crash replays instead of losing messages.
		if err := cl.CommitUncommittedOffsets(work); err != nil {
			slog.Error("commit", "err", err)
		}
	}
	slog.Info("worker stopping")
}

var tracer = otel.Tracer("relay/worker")

var (
	deliveries    = promauto.NewCounterVec(prometheus.CounterOpts{Name: "relay_worker_deliveries_total", Help: "Messages handed to a gateway or the inbox, by gateway status."}, []string{"status"})
	sendToHandoff = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "relay_worker_delivery_seconds",
		Help:    "Time from the api accepting a message to a gateway or the inbox taking it.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})
)

// deliver retries until it succeeds, or returns false if quit fires first.
func deliver(ctx, quit context.Context, gw relayv1.GatewayClient, in *inbox.Inbox, r *kgo.Record) bool {
	ctx, span := tracer.Start(otel.GetTextMapPropagator().Extract(ctx, telemetry.RecordCarrier{R: r}), "deliver",
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("device.id", string(r.Key))))
	defer span.End()

	var req relayv1.DeliverRequest
	if err := proto.Unmarshal(r.Value, &req); err != nil {
		slog.Error("bad record, skipping", "offset", r.Offset, "err", err)
		return true
	}

	for backoff := 100 * time.Millisecond; ; backoff = min(backoff*2, 5*time.Second) {
		// The lb hashes on this header, so the call lands on the gateway holding the device.
		res, err := gw.Deliver(metadata.AppendToOutgoingContext(ctx, "x-device-id", req.DeviceId), &req)
		if err == nil && res.Status == relayv1.DeliverResponse_OFFLINE {
			err = in.Store(ctx, req.DeviceId, req.Notification)
		}
		if err == nil {
			span.SetAttributes(attribute.String("delivery.status", res.Status.String()))
			deliveries.WithLabelValues(res.Status.String()).Inc()
			sendToHandoff.Observe(time.Since(time.UnixMilli(req.Notification.GetSentAtUnixMs())).Seconds())
			slog.Debug("delivered", "device", req.DeviceId, "message", req.Notification.GetMessageId(), "status", res.Status)
			return true
		}
		span.RecordError(err)
		slog.Warn("delivery failed, retrying", "device", req.DeviceId, "err", err, "in", backoff)
		select {
		case <-quit.Done():
			return false
		case <-time.After(backoff):
		}
	}
}
