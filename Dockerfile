# 多阶段构建：Go 静态二进制 + 控制台（frontend/dist 已随仓库提交，go:embed 打进二进制）
FROM golang:1.27-alpine AS build
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mini-nacos ./cmd/mini-nacos

FROM alpine:3.20
RUN addgroup -S -g 10001 mininacos \
 && adduser -S -D -H -u 10001 -G mininacos mininacos \
 && mkdir -p /data && chown mininacos:mininacos /data
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/mini-nacos /usr/local/bin/mini-nacos

# 数据目录走 --data-dir/etc 环境变量；默认端口 8848，数据落 /data（配合命名卷持久化）
ENV MININACOS_PORT=8848 \
    MININACOS_DATA_DIR=/data
USER mininacos
EXPOSE 8848
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -q -O - "http://127.0.0.1:${MININACOS_PORT}/healthz" >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/mini-nacos", "server"]
