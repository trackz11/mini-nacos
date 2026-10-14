#!/bin/sh
# M2 验收脚本（design-m2 §12）：配置热更新推送、服务实例推送、重启后自动重连恢复。
# 依赖 curl + go（examples/subscriber 由 go run 驱动）；任一步失败即退出非零。
# 内容长度 1/2/3 字节作为确定性断言（subscriber 输出 len=N 行）。
set -eu

PORT="${PORT:-18849}"
BIN="./bin/mini-nacos"
DATA="$(mktemp -d)"
SRV_PID=""
SUB_PID=""
SUB_LOG="$(mktemp)"

cleanup() {
  if [ -n "$SUB_PID" ]; then
    kill "$SUB_PID" 2>/dev/null || true
    wait "$SUB_PID" 2>/dev/null || true
  fi
  if [ -n "$SRV_PID" ]; then
    kill "$SRV_PID" 2>/dev/null || true
    wait "$SRV_PID" 2>/dev/null || true
  fi
  rm -rf "$DATA" "$SUB_LOG"
}
trap cleanup EXIT INT TERM

case "$PORT" in
  '' | *[!0-9]*) echo "FAIL: PORT must be numeric, got '$PORT'"; exit 1 ;;
esac

start_server() {
  "$BIN" server --port "$PORT" --data-dir "$DATA" \
    --lease-ttl 1s --evict-after 2s --check-every 200ms --log-level error &
  SRV_PID=$!
  i=0
  while [ "$i" -lt 50 ]; do
    if curl -sf "http://127.0.0.1:$PORT/healthz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
    i=$((i + 1))
  done
  echo "FAIL: server did not become healthy in 5s"
  return 1
}

cli() { "$BIN" "$@" --server "127.0.0.1:$PORT"; }

# wait_log <pattern> <timeout_seconds>
wait_log() {
  i=0
  while [ "$i" -lt $(($2 * 10)) ]; do
    if grep -q "$1" "$SUB_LOG" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
    i=$((i + 1))
  done
  echo "FAIL: pattern '$1' not found in subscriber log within ${2}s"
  cat "$SUB_LOG" || true
  return 1
}

reg() {
  curl -sf -X POST "http://127.0.0.1:$PORT/v1/ns/instance" \
    -H 'Content-Type: application/json' -d "$1" >/dev/null
}

echo "== 1. 启动 server，发布 v1（1 字节），订阅者收到初始推送"
start_server
cli config publish --data-id app.yaml --content "a" >/dev/null
go run ./examples/subscriber --addr "127.0.0.1:$PORT" --data-id app.yaml --service order-svc \
  >"$SUB_LOG" 2>&1 &
SUB_PID=$!
wait_log "CONFIG app.yaml.*len=1" 20

echo "== 2. 发布 v2（2 字节）→ 5s 内热更新推送"
cli config publish --data-id app.yaml --content "bb" >/dev/null
wait_log "len=2" 5

echo "== 3. 注册两个实例 → 服务推送 count=2"
reg '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}'
reg '{"serviceName":"order-svc","ip":"10.0.0.1","port":8082}'
wait_log "SERVICE order-svc count=2" 5

echo "== 4. 重启 server → 订阅者退避重连，发布 v3（3 字节）应收到推送"
kill "$SRV_PID"
wait "$SRV_PID" 2>/dev/null || true
SRV_PID=""
start_server
cli config publish --data-id app.yaml --content "ccc" >/dev/null
wait_log "len=3" 15

echo "PASS: accept-m2"
