.PHONY: proto build test run tidy

# Generate Go code from the protobuf definition. Requires protoc plus the Go
# plugins (see README for one-time install).
proto:
	protoc \
		--go_out=. --go_opt=module=github.com/hernandezcruzhecto/go-microservice \
		--go-grpc_out=. --go-grpc_opt=module=github.com/hernandezcruzhecto/go-microservice \
		proto/ingest.proto

tidy:
	go mod tidy

build:
	go build ./...

test:
	go test ./... -race -count=1

run:
	go run ./cmd/server
