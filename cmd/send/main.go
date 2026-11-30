package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"time"

	relayv1 "github.com/iviraa/relay/gen/relay/v1"
	"github.com/iviraa/relay/internal/tlsconf"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	target := flag.String("api", "localhost:7001", "send api address")
	n := flag.Int("n", 10000, "messages to send")
	devices := flag.Int("devices", 1000, "send to device-0 .. device-(devices-1)")
	workers := flag.Int("c", 32, "concurrent senders")
	rate := flag.Int("rate", 0, "messages per second across all senders, 0 for as fast as possible")
	certs := flag.String("certs", "certs", "directory with ca.crt, relay.crt, relay.key")
	flag.Parse()
	tlsCfg, err := tlsconf.Load(*certs)
	if err != nil {
		slog.Error("load certs", "err", err)
		os.Exit(1)
	}

	// A shared ticker paces all senders, so latency is measured at a steady load.
	var tick <-chan time.Time
	if *rate > 0 {
		tick = time.NewTicker(time.Second / time.Duration(*rate)).C
	}

	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		slog.Error("dial", "err", err)
		os.Exit(1)
	}
	defer conn.Close()
	client := relayv1.NewSenderClient(conn)

	var next, failed atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for range *workers {
		wg.Go(func() {
			for next.Add(1) <= int64(*n) {
				if tick != nil {
					<-tick
				}
				_, err := client.Send(context.Background(), &relayv1.SendRequest{
					DeviceId: fmt.Sprintf("device-%d", rand.N(*devices)),
					Title:    "load",
				})
				if err != nil {
					failed.Add(1)
				}
			}
		})
	}
	wg.Wait()

	elapsed := time.Since(start)
	slog.Info("done", "sent", *n, "failed", failed.Load(), "elapsed", elapsed.Round(time.Millisecond),
		"per_sec", int(float64(*n)/elapsed.Seconds()))
}
