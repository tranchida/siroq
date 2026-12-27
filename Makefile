BINARY := bin/siroq

.PHONY: all build test test-race vet ui-gen proto ctk clean run

all: build

build:
	@mkdir -p bin
	go build -o $(BINARY) ./cmd/siroq

ui-gen:
	templ generate

proto:
	protoc -I proto --go_out=gen --go_opt=paths=source_relative --go-grpc_out=gen --go-grpc_opt=paths=source_relative proto/siroq/v1/gateway.proto

ctk:
	./scripts/run-ctk.sh

test:
	go test ./...

test-race:
	go test -race -count=1 ./...

vet:
	go vet ./...

clean:
	rm -rf bin/ data/

run: build
	./$(BINARY) start
