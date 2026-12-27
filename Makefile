BINARY := bin/siroq

.PHONY: all build test test-race vet ui-gen clean run

all: build

build:
	@mkdir -p bin
	go build -o $(BINARY) ./cmd/siroq

ui-gen:
	templ generate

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
