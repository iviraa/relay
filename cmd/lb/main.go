package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"os"
	"strings"

	"github.com/iviraa/relay/internal/ring"
)

type backendKey struct{}

func main() {
	addr := flag.String("addr", ":7080", "listen address")
	backends := flag.String("backends", "localhost:7002", "comma-separated gateway addresses")
	flag.Parse()

	// gRPC runs on HTTP/2; without TLS that means h2c on both sides.
	h2c := new(http.Protocols)
	h2c.SetUnencryptedHTTP2(true)

	r := ring.New(strings.Split(*backends, ","))
	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = pr.In.Context().Value(backendKey{}).(string)
		},
		Transport:     &http.Transport{Protocols: h2c},
		FlushInterval: -1, // stream frames through immediately
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		id := req.Header.Get("x-device-id")
		if id == "" {
			http.Error(w, "missing x-device-id", http.StatusBadRequest)
			return
		}
		b := r.Get(id)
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
