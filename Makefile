.PHONY: proto build up down certs kind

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

# Dev CA plus one cert valid for local runs and the kind cluster's service names.
certs:
	mkdir -p certs
	openssl ecparam -name prime256v1 -genkey -noout -out certs/ca.key
	openssl req -x509 -new -key certs/ca.key -subj /CN=relay-ca -days 3650 -out certs/ca.crt
	openssl ecparam -name prime256v1 -genkey -noout -out certs/relay.key
	openssl req -new -key certs/relay.key -subj /CN=relay -out certs/relay.csr
	printf 'subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:lb,DNS:api,DNS:*.gateway\nextendedKeyUsage=serverAuth,clientAuth\n' > certs/ext
	openssl x509 -req -in certs/relay.csr -CA certs/ca.crt -CAkey certs/ca.key -CAcreateserial -days 825 -extfile certs/ext -out certs/relay.crt

kind:
	kind get clusters | grep -qx relay || kind create cluster --name relay
	docker build -t relay:dev .
	kind load docker-image relay:dev --name relay
	kubectl apply -f k8s/deps.yaml
	kubectl -n relay create secret generic relay-certs --from-file=certs/ca.crt --from-file=certs/relay.crt --from-file=certs/relay.key --dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -f k8s/relay.yaml
	kubectl -n relay rollout restart deploy/lb deploy/api deploy/worker statefulset/gateway
