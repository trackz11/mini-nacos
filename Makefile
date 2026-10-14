build:
	go build -o bin/mini-nacos ./cmd/mini-nacos

# 控制台：安装依赖并构建 frontend/dist（随后 make build 会经 go:embed 打进二进制）；
# 未执行时 build 仍可编译——embed 的是占位页（design-m5 §3.1）
console:
	cd frontend && npm ci && npm run build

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

.PHONY: build console test lint accept-m1 accept-m2 accept-m3
