build:
	go build -o bin/mini-nacos ./cmd/mini-nacos

test:
	go test ./... -race -count=1

lint:
	golangci-lint run

accept-m1: build
	./scripts/accept-m1.sh

accept-m2: build
	./scripts/accept-m2.sh

accept-m3: build
	./scripts/accept-m3.sh

.PHONY: build test lint accept-m1 accept-m2 accept-m3
