# relay

A small push notification delivery system in Go. An app sends a message for a device, and relay gets it to that device over a long-lived gRPC stream, or holds onto it until the device comes back.

## How it works

```
  app ──Send──▶ api ──▶ Kafka (keyed by device)
                              │
                           workers
                              │ Deliver
                              ▼
                     lb (consistent hashing)
                    ╱         │          ╲
               gateway     gateway     gateway
                  │           │           │
               devices     devices     devices     (long-lived gRPC streams)

  device offline? ──▶ Postgres inbox ──▶ flushed when it reconnects
```

- **api** takes a message and writes it to Kafka, keyed by device id so one device's messages stay in order.
- **workers** read from Kafka and call `Deliver` through the load balancer. Offsets are committed only after a message is handed off, so a crashed worker replays instead of losing anything.
- **lb** is a small HTTP/2 proxy. It hashes the device id onto a ring of gateways, so a device's stream and every `Deliver` call for it land on the same gateway. It health checks the gateways and, when one leaves or joins, cuts only the streams whose owner changed.
- **gateways** hold the device streams. On shutdown they report unhealthy first, wait for the lb to notice, then close their streams so devices reconnect somewhere else.
- **inbox** keeps messages for offline devices (24h). Writes are idempotent, so a Kafka replay doesn't duplicate them.

Everything talks over mutual TLS, and each message gets one trace across api, Kafka, worker, lb and gateway.

## Layout

| path | what |
|---|---|
| `cmd/api` | gRPC send API, writes to Kafka |
| `cmd/worker` | Kafka consumer, delivers through the lb |
| `cmd/lb` | load balancer: hash ring, health checks, rebalancing |
| `cmd/gateway` | holds device streams, drains on SIGTERM |
| `cmd/sim` | simulated devices, reports latency percentiles |
| `cmd/send` | load generator |
| `internal/` | ring, inbox, gateway server, TLS and tracing setup |
| `k8s/` | manifests for a local kind cluster |

## Running it

You need Go, Docker and openssl.

```bash
make certs   # dev CA and a cert for the services
make up      # kafka, postgres, jaeger, prometheus, grafana
make build
```

Then in separate terminals:

```bash
for p in 7012 7013 7014; do ./bin/gateway -addr :$p -metrics :$((p+2100)) & done
./bin/lb -backends localhost:7012,localhost:7013,localhost:7014
./bin/api
./bin/worker
./bin/sim -devices 1000
./bin/send -n 10000 -devices 1000 -rate 2000
```

Set `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317` before starting the services to turn on tracing.

- Grafana: http://localhost:3001
- Jaeger: http://localhost:16686
- Prometheus: http://localhost:9090

To run it on Kubernetes instead: `make kind` (needs kind and kubectl).

## Numbers

Everything on one machine, 3 gateways. Latency is from the api accepting a message to the device receiving it.

| devices | load | delivered | p50 | p99 |
|---|---|---|---|---|
| 2,000 | ~5,000 msg/s, no TLS | 25,000 / 25,000 | 15 ms | 24 ms |
| 10,000 | ~5,000 msg/s, no TLS | 25,000 / 25,000 | 16 ms | 36 ms |
| 15,000 | ~5,000 msg/s, no TLS | 24,751 live, 249 via inbox | 17 ms | 47 ms |
| 3,000 | 3,000 msg/s, mTLS + tracing | 150,000 / 150,000 | 12 ms | 18 ms |

## Known limits

- All services share one certificate. Separate certs per service would be the next step.
- Expired inbox rows are hidden but never deleted.
- A message stored while its device is in the middle of connecting waits until the next reconnect.
- Delivery is at least once, so a device can see the same message twice and should dedupe by message id.
