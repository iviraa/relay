.PHONY: proto build up down

proto:
	protoc -I proto --go_out=. --go_opt=module=github.com/iviraa/relay \
		--go-grpc_out=. --go-grpc_opt=module=github.com/iviraa/relay \
		proto/relay/v1/relay.proto

build:
	go build -o bin/ ./cmd/...

up:
	docker compose up -d

down:
	docker compose down
