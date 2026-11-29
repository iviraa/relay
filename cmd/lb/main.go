package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type backendKey struct{}

func main() {
	addr := flag.String("addr", ":7080", "listen address")
	backends := flag.String("backends", "localhost:7002", "comma-separated gateway addresses")
	every := flag.Duration("health-interval", time.Second, "how often to health check each gateway")
	metrics := flag.String("metrics", ":9180", "prometheus metrics address")
	flag.Parse()

	bal := newBalancer(strings.Split(*backends, ","))
	for _, b := range bal.backends {
		go bal.watch(context.Background(), b, *every)
	}

	prometheus.MustRegister(prometheus.NewGaugeFunc(
		prometheus.GaugeOpts{Name: "relay_lb_streams", Help: "Device streams proxied right now."},
		func() float64 { return float64(bal.activeStreams()) },
	))
	go http.ListenAndServe(*metrics, promhttp.Handler())

	// gRPC runs on HTTP/2; without TLS that means h2c on both sides.
	h2c := new(http.Protocols)
	h2c.SetUnencryptedHTTP2(true)

	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = pr.In.Context().Value(backendKey{}).(string)
		},
		Transport:     &http.Transport{Protocols: h2c},
		FlushInterval: -1, // stream frames through immediately
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if !errors.Is(err, context.Canceled) {
				slog.Warn("proxy", "path", r.URL.Path, "err", err)
			}
			w.WriteHeader(http.StatusBadGateway)
		},
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		id := req.Header.Get("x-device-id")
		if id == "" {
			http.Error(w, "missing x-device-id", http.StatusBadRequest)
			return
		}

		// Device streams are tracked so a ring change can move them.
		if strings.HasSuffix(req.URL.Path, "/Connect") {
			ctx, cancel := context.WithCancel(req.Context())
			defer cancel()
			s := bal.open(id, cancel)
			if s == nil {
				http.Error(w, "no gateway available", http.StatusServiceUnavailable)
				return
			}
			defer bal.close(s)
			proxy.ServeHTTP(w, req.WithContext(context.WithValue(ctx, backendKey{}, s.backend)))
			return
		}

		b := bal.pick(id)
		if b == "" {
			http.Error(w, "no gateway available", http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, req.WithContext(context.WithValue(req.Context(), backendKey{}, b)))
	})

	srv := &http.Server{Addr: *addr, Handler: handler, Protocols: h2c}
	slog.Info("lb listening", "addr", *addr, "backends", *backends)
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("serve", "err", err)
		os.Exit(1)
	}
}
