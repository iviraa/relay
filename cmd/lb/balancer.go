package main

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iviraa/relay/internal/ring"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

var (
	healthyBackends = promauto.NewGauge(prometheus.GaugeOpts{Name: "relay_lb_healthy_backends", Help: "Gateways currently in the ring."})
	movedStreams    = promauto.NewCounter(prometheus.CounterOpts{Name: "relay_lb_moved_streams_total", Help: "Device streams cut because their owner changed."})
)

type stream struct {
	id      string
	backend string
	cancel  context.CancelFunc
}

type balancer struct {
	backends []string
	creds    credentials.TransportCredentials
	ring     atomic.Pointer[ring.Ring]

	mu      sync.Mutex
	healthy map[string]bool
	streams map[*stream]struct{}
}

func newBalancer(backends []string, creds credentials.TransportCredentials) *balancer {
	b := &balancer{backends: backends, creds: creds, healthy: map[string]bool{}, streams: map[*stream]struct{}{}}
	b.ring.Store(ring.New(nil))
	return b
}

func (b *balancer) pick(id string) string {
	return b.ring.Load().Get(id)
}

// open picks under the lock so a ring change can't slip in before the stream is tracked.
func (b *balancer) open(id string, cancel context.CancelFunc) *stream {
	b.mu.Lock()
	defer b.mu.Unlock()
	backend := b.ring.Load().Get(id)
	if backend == "" {
		return nil
	}
	s := &stream{id: id, backend: backend, cancel: cancel}
	b.streams[s] = struct{}{}
	return s
}

func (b *balancer) close(s *stream) {
	b.mu.Lock()
	delete(b.streams, s)
	b.mu.Unlock()
}

// setHealth rebuilds the ring on any change and cuts streams whose owner moved,
// so those devices reconnect to the gateway that now owns them.
func (b *balancer) setHealth(backend string, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.healthy[backend] == ok {
		return
	}
	b.healthy[backend] = ok

	var up []string
	for _, be := range b.backends {
		if b.healthy[be] {
			up = append(up, be)
		}
	}
	r := ring.New(up)
	b.ring.Store(r)

	moved := 0
	for s := range b.streams {
		if r.Get(s.id) != s.backend {
			s.cancel()
			delete(b.streams, s)
			moved++
		}
	}
	healthyBackends.Set(float64(len(up)))
	movedStreams.Add(float64(moved))
	slog.Info("backend health changed", "backend", backend, "healthy", ok, "up", len(up), "moved_streams", moved)
}

func (b *balancer) activeStreams() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.streams)
}

func (b *balancer) watch(ctx context.Context, backend string, every time.Duration) {
	conn, err := grpc.NewClient(backend, grpc.WithTransportCredentials(b.creds))
	if err != nil {
		slog.Error("health client", "backend", backend, "err", err)
		return
	}
	defer conn.Close()
	hc := healthpb.NewHealthClient(conn)

	for {
		c, cancel := context.WithTimeout(ctx, every/2)
		res, err := hc.Check(c, &healthpb.HealthCheckRequest{})
		cancel()
		b.setHealth(backend, err == nil && res.Status == healthpb.HealthCheckResponse_SERVING)

		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}
