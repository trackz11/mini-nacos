#!/bin/sh
# M1 验收脚本（design-m1.md §12）：注册→TTL 摘除→幂等→优雅退出→重启僵尸恢复。
# 仅依赖 curl + grep；任一步失败即退出非零。
set -eu

PORT="${PORT:-18848}"
case "$PORT" in
  '' | *[!0-9]*) echo "FAIL: PORT must be numeric, got '$PORT'"; exit 1 ;;
esac
BIN="./bin/mini-nacos"
DATA="$(mktemp -d)"
PID=""

cleanup() {
  if [ -n "$PID" ]; then
    kill "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
  rm -rf "$DATA"
}
trap cleanup EXIT INT TERM

start_server() {
  "$BIN" server --port "$PORT" --data-dir "$DATA" \
    --lease-ttl 1s --evict-after 2s --check-every 200ms --log-level error &
  PID=$!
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

reg() {
  curl -sf -X POST "http://127.0.0.1:$PORT/v1/ns/instance" \
    -H 'Content-Type: application/json' -d "$1" >/dev/null
}

LIST="http://127.0.0.1:$PORT/v1/ns/instance/list?serviceName=order-svc"
HTTP_CODE='curl -s -o /dev/null -w %{http_code}'

echo "== 1. 启动（lease-ttl 1s / evict-after 2s）并注册 3 实例"
start_server
for p in 8081 8082 8083; do
  reg "{\"serviceName\":\"order-svc\",\"ip\":\"10.0.0.1\",\"port\":$p}"
done
curl -s "$LIST" | grep -q '"count":3,' || { echo "FAIL: expect 3 instances"; exit 1; }

# 心跳：存在 → 200；未知实例 → 404
curl -sf -X PUT "http://127.0.0.1:$PORT/v1/ns/beat" -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}' >/dev/null
code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT "http://127.0.0.1:$PORT/v1/ns/beat" \
  -H 'Content-Type: application/json' -d '{"serviceName":"order-svc","ip":"10.9.9.9","port":1}')
[ "$code" = "404" ] || { echo "FAIL: expect 404 beating unknown instance, got $code"; exit 1; }

echo "== 2. 停止心跳 1.6s：不健康（healthyOnly=0）但实例仍在"
sleep 1.6
curl -s "$LIST&healthyOnly=true" | grep -q '"count":0,' || { echo "FAIL: expect 0 healthy"; exit 1; }
curl -s "$LIST" | grep -q '"count":3,' || { echo "FAIL: expect 3 before evict"; exit 1; }

echo "== 3. 再等 2s：彻底摘除，服务消失（404）"
sleep 2
code=$(curl -s -o /dev/null -w '%{http_code}' "$LIST")
[ "$code" = "404" ] || { echo "FAIL: expect 404 after evict, got $code"; exit 1; }

echo "== 4. 重复注册幂等 + 主动注销"
reg '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}'
reg '{"serviceName":"order-svc","ip":"10.0.0.1","port":8082}'
reg '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}' # 重复注册：更新而非新增
curl -s "$LIST" | grep -q '"count":2,' || { echo "FAIL: expect 2 after idempotent register"; exit 1; }
curl -sf -X DELETE "http://127.0.0.1:$PORT/v1/ns/instance" -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}' >/dev/null
code=$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "http://127.0.0.1:$PORT/v1/ns/instance" \
  -H 'Content-Type: application/json' -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}')
[ "$code" = "404" ] || { echo "FAIL: expect 404 re-deregistering, got $code"; exit 1; }
curl -s "$LIST" | grep -q '"count":1,' || { echo "FAIL: expect 1 after deregister"; exit 1; }

echo "== 5. SIGTERM 优雅退出 → 重启：WAL 重放（僵尸语义：先 1，巡检后 0）"
kill "$PID"
wait "$PID" 2>/dev/null || true
PID=""
start_server
curl -s "$LIST" | grep -q '"count":1,' || { echo "FAIL: expect replayed zombie right after restart"; exit 1; }
sleep 3.5
code=$(curl -s -o /dev/null -w '%{http_code}' "$LIST")
[ "$code" = "404" ] || { echo "FAIL: expect zombies evicted after restart, got $code"; exit 1; }

echo "PASS: accept-m1"
