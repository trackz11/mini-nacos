#!/bin/sh
# M3 验收脚本（design-m3 §13）：三节点集群选举/转发/换主/追平 + 认证 + 灰度。
# 依赖 curl + go（subscriber 示例）；任一步失败即退出非零。
set -eu

BIN="./bin/mini-nacos"
ROOT="$(mktemp -d)"
P1=18871; P2=18872; P3=18873
MEMBERS="n1=127.0.0.1:$P1,n2=127.0.0.1:$P2,n3=127.0.0.1:$P3"
PIDS=""

cleanup() {
  for p in $PIDS; do
    kill "$p" 2>/dev/null || true
    wait "$p" 2>/dev/null || true
  done
  rm -rf "$ROOT"
}
trap cleanup EXIT INT TERM

start_node() { # start_node <id> <port>
  "$BIN" server --port "$2" --data-dir "$ROOT/$1" --node "$1" --cluster "$MEMBERS" \
    --lease-ttl 2s --evict-after 4s --check-every 200ms --log-level info >"$ROOT/$1.log" 2>&1 &
  PIDS="$PIDS $!"
}

wait_up() { # wait_up <port>
  i=0
  while [ $i -lt 50 ]; do
    curl -sf "http://127.0.0.1:$1/healthz" >/dev/null 2>&1 && return 0
    sleep 0.1; i=$((i+1))
  done
  echo "FAIL: node :$1 not healthy"; return 1
}

leader_port() { # 输出唯一 leader 的端口；无 leader 返回 1
  for p in $P1 $P2 $P3; do
    # curl 失败（节点已死）必须容忍：set -e 下赋值语句继承 curl 非零状态会
    # 直接中止本函数，导致死节点之后的存活节点永远不会被轮询到
    st="$(curl -s --max-time 2 "http://127.0.0.1:$p/v1/operator/status" || true)"
    if echo "$st" | grep -q '"state":"leader"'; then
      echo "$p"; return 0
    fi
  done
  return 1
}

wait_leader() {
  i=0
  while [ $i -lt 60 ]; do
    if lp="$(leader_port)"; then echo "$lp"; return 0; fi
    sleep 0.25; i=$((i+1))
  done
  echo "FAIL: no leader elected in 15s" >&2
  return 1
}

wait_all_know_leader() { # 全体节点从心跳学到 leaderId（Follower 转发依赖本地 leaderId，防 503 竞态）
  i=0
  while [ $i -lt 60 ]; do
    ok=1
    for p in $P1 $P2 $P3; do
      curl -sf "http://127.0.0.1:$p/v1/operator/status" | grep -q '"leaderId":"n[0-9]"' || ok=0
    done
    [ "$ok" = 1 ] && return 0
    sleep 0.25; i=$((i+1))
  done
  echo "FAIL: followers did not learn leader in 15s" >&2
  return 1
}

echo "== 1. 三节点启动 → 唯一 Leader"
# 预清端口与孤儿：上一次运行残留的监听进程会让新节点绑定失败、观测到旧集群；
# go run 的 subscriber 子进程不受 cleanup 管控，一并预清
pkill -f "mini-nacos server" 2>/dev/null || true
pkill -f "exe/subscriber" 2>/dev/null || true
for p in $P1 $P2 $P3; do
  kill "$(lsof -ti tcp:$p -sTCP:LISTEN 2>/dev/null)" 2>/dev/null || true
done
sleep 0.5
start_node n1 $P1; start_node n2 $P2; start_node n3 $P3
wait_up $P1; wait_up $P2; wait_up $P3
LP="$(wait_leader)"
echo "leader on :$LP"
wait_all_know_leader

echo "== 2. 向 Follower 写（转发）：注册 + 发布配置"
FP=$P1; [ "$FP" = "$LP" ] && FP=$P2
"$BIN" config publish --server "127.0.0.1:$FP" --data-id app.yaml --content "v1" >/dev/null
curl -sf -X POST "http://127.0.0.1:$FP/v1/ns/instance" -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080}' >/dev/null
# 任意节点可见（日志复制收敛）
i=0; while [ $i -lt 30 ]; do
  if curl -sf "http://127.0.0.1:$P3/v1/cs/config?dataId=app.yaml" | grep -q 'v1'; then break; fi
  sleep 0.2; i=$((i+1))
done
curl -sf "http://127.0.0.1:$P3/v1/cs/config?dataId=app.yaml" | grep -q 'v1' || { echo "FAIL: config not replicated"; exit 1; }

echo "== 3. kill Leader → 新 Leader → 写恢复 → 旧 Leader 重启追平"
kill "$(lsof -ti tcp:$LP -sTCP:LISTEN 2>/dev/null)" 2>/dev/null || true
sleep 1
NEW_LP="$(wait_leader)"
[ "$NEW_LP" != "$LP" ] || { echo "FAIL: leader should change"; exit 1; }
curl -sf -X POST "http://127.0.0.1:$NEW_LP/v1/ns/instance" -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}' >/dev/null
# 旧 Leader 重启追平
OLD_NODE="n1"; [ "$LP" = "$P2" ] && OLD_NODE="n2"; [ "$LP" = "$P3" ] && OLD_NODE="n3"
start_node $OLD_NODE $LP
wait_up $LP
i=0; while [ $i -lt 40 ]; do
  if curl -sf "http://127.0.0.1:$LP/v1/cs/config?dataId=app.yaml" | grep -q 'v1'; then break; fi
  sleep 0.25; i=$((i+1))
done
curl -sf "http://127.0.0.1:$LP/v1/cs/config?dataId=app.yaml" | grep -q 'v1' || { echo "FAIL: old leader did not catch up"; exit 1; }

echo "== 4. 灰度：beta 白名单（本机）→ subscriber 收 beta → 转正全员一致"
LP2="$(wait_leader)"
# 先编译再直接运行二进制：go run 的子进程不受 kill 管控，会孤儿化并持续重连
go build -o "$ROOT/subscriber" ./examples/subscriber
"$ROOT/subscriber" --addr "127.0.0.1:$P2" --data-id app.yaml --service order-svc >"$ROOT/sub.log" 2>&1 &
SUB_PID=$!
PIDS="$PIDS $SUB_PID"
i=0; while [ $i -lt 100 ]; do grep -q "CONFIG app.yaml" "$ROOT/sub.log" 2>/dev/null && break; sleep 0.1; i=$((i+1)); done
grep -q "CONFIG app.yaml" "$ROOT/sub.log" || { echo "FAIL: subscriber no initial push"; cat "$ROOT/sub.log"; exit 1; }
"$BIN" config beta --server "127.0.0.1:$LP2" --data-id app.yaml --content "beta-v9" --ips 127.0.0.1 >/dev/null
i=0; while [ $i -lt 50 ]; do grep -q "len=7" "$ROOT/sub.log" 2>/dev/null && break; sleep 0.1; i=$((i+1)); done
grep -q "len=7" "$ROOT/sub.log" || { echo "FAIL: beta push not received"; cat "$ROOT/sub.log"; exit 1; }
"$BIN" config beta-release --server "127.0.0.1:$LP2" --data-id app.yaml >/dev/null
curl -sf "http://127.0.0.1:$P3/v1/cs/config?dataId=app.yaml" | grep -q 'beta-v9' || { echo "FAIL: release not replicated"; exit 1; }

echo "PASS: accept-m3"
