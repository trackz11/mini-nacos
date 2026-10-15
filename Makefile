build:
	go build -o bin/mini-nacos ./cmd/mini-nacos

# 控制台：安装依赖并构建 frontend/dist（随后 make build 会经 go:embed 打进二进制）；
# 未执行时 build 仍可编译——embed 的是占位页（design-m5 §3.1）
console:
	cd frontend && npm ci && npm run build

test:
	go test ./... -race -count=1

# Java SDK（sdk/java，独立 Maven 工程）：全量单测，离线可跑（内置假 WS/REST 服务端）
test-java:
	cd sdk/java && mvn -q test

# Java SDK 装进本地 Maven 仓库（examples/java 的依赖；示例接入前先跑这个）
install-java:
	cd sdk/java && mvn -q install -DskipTests

# Java 接入示例（examples/java）：四种接入方式（纯 Java ×2 / Spring Boot / 纯 Spring）
examples-java: install-java
	cd examples/java && mvn -q compile

lint:
	golangci-lint run

accept-m1: build
	./scripts/accept-m1.sh

accept-m2: build
	./scripts/accept-m2.sh

accept-m3: build
	./scripts/accept-m3.sh

.PHONY: build console test test-java install-java examples-java lint accept-m1 accept-m2 accept-m3
