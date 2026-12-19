# Docker 部署参数：可用 make docker-deploy DOCKER_PORT=18848 或 DOCKER_PLATFORM=linux/amd64 覆盖
DOCKER_IMAGE ?= mini-nacos
DOCKER_TAG ?= latest
DOCKER_CONTAINER ?= mini-nacos
DOCKER_PORT ?= 8848
DOCKER_VOLUME ?= mini-nacos-data
DOCKER_PLATFORM ?=
# 追加给服务端的参数（如 DOCKER_ARGS="--auth=true"）
DOCKER_ARGS ?=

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

# ---------- Docker 部署 ----------

# 构建镜像（改过前端先 make console；dist 已提交，默认直接可构建）
docker-build:
	docker build $(if $(DOCKER_PLATFORM),--platform $(DOCKER_PLATFORM)) -t $(DOCKER_IMAGE):$(DOCKER_TAG) .

# 部署/更新：构建镜像 → 替换同名容器 → 后台运行；数据落命名卷（重建容器不丢配置与历史）
docker-deploy: docker-build
	docker rm -f $(DOCKER_CONTAINER) 2>/dev/null || true
	docker volume create $(DOCKER_VOLUME) >/dev/null
	docker run -d --name $(DOCKER_CONTAINER) \
		--restart unless-stopped \
		-p $(DOCKER_PORT):8848 \
		-v $(DOCKER_VOLUME):/data \
		$(if $(DOCKER_PLATFORM),--platform $(DOCKER_PLATFORM)) \
		$(DOCKER_IMAGE):$(DOCKER_TAG) $(DOCKER_ARGS)
	@echo "mini-nacos deployed: http://localhost:$(DOCKER_PORT)/ (container=$(DOCKER_CONTAINER), volume=$(DOCKER_VOLUME))"

# 查看容器日志（Ctrl-C 退出）
docker-logs:
	docker logs -f $(DOCKER_CONTAINER)

# 停止并删除容器（保留数据卷，下次部署可继续用）
docker-stop:
	docker rm -f $(DOCKER_CONTAINER) >/dev/null 2>&1 || true

# 彻底清理：容器 + 数据卷 + 镜像（数据卷里的配置/历史会一并删除，不可恢复）
docker-clean: docker-stop
	docker volume rm $(DOCKER_VOLUME) >/dev/null 2>&1 || true
	docker rmi $(DOCKER_IMAGE):$(DOCKER_TAG) >/dev/null 2>&1 || true

.PHONY: build console test test-java install-java examples-java lint accept-m1 accept-m2 accept-m3 \
	docker-build docker-deploy docker-logs docker-stop docker-clean
