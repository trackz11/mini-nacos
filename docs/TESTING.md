# mini-nacos 全量测试指南

按本文**从上到下**依次执行，即可完成从单机到集群、从功能到安全的全部验证。每一步都给出命令与预期输出；任何一步与预期不符即停止排查。预计全程 15~20 分钟。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.0 | 2026-10-14 | zelin | 初版：自动化测试 → 验收脚本 → 手动功能/SDK/集群/认证/灰度，按序执行 |
| v1.1 | 2026-10-14 | zelin | M4 增量：配置历史/回滚（§3.3）、SDK 鉴权与多地址（§4/§6）、/metrics 与线性一致读（§8） |
| v1.2 | 2026-10-15 | zelin | M5 增量：命名空间管理、订阅查询、配置导入导出（§9）、Web 控制台（§9.4） |
| v1.3 | 2026-10-15 | zelin | M6 增量：服务级元数据/防雪崩、权重热调、持久实例服务端探测（§10） |
| v1.4 | 2026-10-15 | zelin | M7 增量：TLS（dev 自签/文件证书）、请求级 trace、每 IP 限流（§11） |
| v1.5 | 2026-10-15 | zelin | M8 增量：JWT 主动吊销（黑名单+用户水位）、SDK 本地容灾快照（§12） |

---

## 0. 环境与准备

要求：Go ≥ 1.22、curl、make（macOS/Linux 通用）。本文所有命令在仓库根目录执行。

```bash
cd mini-nacos
make build          # 产出 bin/mini-nacos
./bin/mini-nacos version   # 预期输出：0.1.0-dev
```

约定：测试用的临时目录放 `/tmp`，测试完的清理命令随每节给出。**遇到端口占用**（`bind: address already in use`）执行：

```bash
pkill -f "mini-nacos server" ; sleep 1
```

---

## 1. 自动化单元测试（一条命令）

```bash
make test
```

**预期**：`ok` 开头共 **19 行**（internal 16 个包 + sdk 3 个包），无 FAIL。关键覆盖点：

| 包 | 验证内容 |
|---|---|
| storage | WAL 半行截断恢复、中部损坏拒启、分段、快照点提升、meta 持久化 |
| raft | 选举、复制提交、Follower 重定向、kill Leader 重选、日志冲突回退、快照恢复、落后节点 InstallSnapshot 追平、ReadIndex 确认与拒绝 |
| naming | Apply 幂等矩阵、TTL 时序、Beat 复活、事件排序与重放抑制、接管宽限、服务元数据/权重热调/防雪崩、持久实例与探测器翻转 |
| configsvc | 发布/同内容 no-op/删除幂等、灰度三命令、快照导出恢复、历史记录与回滚、快照 v2 往返 |
| authsvc | 登录/JWT 过期与篡改、权限矩阵、bootstrap token 一次性、恢复、命名空间引用查询、token 吊销（黑名单/删除水位/快照 v2） |
| nssvc | 命名空间 CRUD 幂等矩阵、隐式 public 保护、快照往返 |
| server | 校验表、认证 401/403、Follower 转发与 503、/metrics 输出、线性一致读头标注、命名空间/订阅/导入导出/控制台静态回退 |
| ws | 订阅差异推送、服务推送、慢消费者断开、灰度白名单推送、订阅快照 |
| metrics | 文本格式渲染、计数累加、label 转义与排序 |
| tlsconf | TLS Source 契约：dev 自签（SAN/有效期/真握手+RootCAs 信任）、证书导出、文件证书加载 |
| tracing | Tracer 契约：id 生成/清洗/ctx 往返 |
| ratelimit | Limiter 契约：Noop/全局桶/每 IP 桶（注入时钟验证令牌数学、并发、GC） |
| sdk | 重连重放、digest 去重、自动心跳重注册、加权轮询、热更新、token 透传、多地址 failover、TLS（https+wss） |

---

## 2. 验收脚本（三套，真二进制）

```bash
make accept-m1   # 预期末行：PASS: accept-m1
make accept-m2   # 预期末行：PASS: accept-m2
make accept-m3   # 预期末行：PASS: accept-m3（约 20 秒，含选主与换主）
```

各脚本内部步骤（见脚本头部注释）：M1 = 注册→TTL 摘除→幂等→重启僵尸自愈；M2 = 热更新推送→服务推送→重启重连；M3 = 三节点选举→Follower 转发→kill Leader 重选→旧 Leader 追平→灰度。脚本各自清理进程与临时目录。

以下手动测试与脚本互为补充，覆盖脚本未展开的观察点。

---

## 3. 单机功能测试（REST）

### 3.1 启动与探活

```bash
./bin/mini-nacos server --port 18848 --data-dir /tmp/m1test --log-level info &
curl -s localhost:18848/healthz        # 预期 {"status":"UP","node":"solo"}
```

### 3.2 注册 / 心跳 / TTL 摘除（对照表）

```bash
# ① 注册 2 个实例
curl -s -X POST localhost:18848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081,"weight":2}'
curl -s -X POST localhost:18848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.2","port":8082}'
# 均预期 {"ok":true}

# ② 查询
curl -s 'localhost:18848/v1/ns/instance/list?serviceName=order-svc'
# 预期 count:2 healthyCount:2，实例按 ip 排序（10.0.0.1 在前），weight 分别为 2 和 1
```

| 步骤 | 命令 | 预期 |
|---|---|---|
| ③ 心跳保活 | `curl -s -X PUT localhost:18848/v1/ns/beat -H 'Content-Type: application/json' -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}'` | `{"ok":true}` |
| ④ 心跳未知实例 | 同上但 ip 改 10.9.9.9 | HTTP 404（SDK 的重注册信号） |
| ⑤ 停止心跳（什么都不做）等 **16 秒** | `curl -s '.../instance/list?serviceName=order-svc'` 与 `...&healthyOnly=true` | 全量 count:2；healthyOnly count:0（15s 判不健康） |
| ⑥ 再等 **15 秒**（累计 31s） | 全量查询 | 两个实例都被摘除：`{"count":0,...}` |
| ⑦ 重复注册幂等 | 再次注册 10.0.0.1:8081 | 列表 count 仍为 1（覆盖更新） |
| ⑧ 主动注销 | `curl -s -X DELETE localhost:18848/v1/ns/instance ... -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}'` | `{"ok":true}`；再删一次 404 |
| ⑨ 参数校验 | 端口 0 / ip 999.1.1.1 / 名字带空格 | 均 400，消息含字段名 |

> 说明：⑤⑥ 的 15s/30s 阈值可用 `--lease-ttl 2s --evict-after 4s --check-every 200ms` 启动来加速观察。

### 3.3 配置中心（REST + CLI）

```bash
./bin/mini-nacos config publish --server 127.0.0.1:18848 --data-id app.yaml --content 'replicas: 1'
./bin/mini-nacos config get     --server 127.0.0.1:18848 --data-id app.yaml   # 输出 replicas: 1
./bin/mini-nacos config list    --server 127.0.0.1:18848                      # 1 条 + digest
```

| 步骤 | 预期 |
|---|---|
| 同内容重复 publish | get 内容不变，updatedAt 不变（同 digest no-op，不触发推送） |
| 改内容 publish | get 到新内容；list 的 digest 变化 |
| 删除再 get | get 404；再 delete 404 |
| 持久化 | kill server 后重启（同 data-dir），get 恢复出厂内容仍在 |
| 历史 | 连续发布 v1/v2/v3 后 `config history --data-id app.yaml` | 3 条记录新→旧（v3 在首行），同内容重复发布不新增记录 |
| 回滚 | `config rollback --data-id app.yaml --version 1` | get 回到 v1 内容；history 新增一条 publish（回滚本身可再回滚） |
| 回滚不存在版本 | `--version 999` | 404 `history entry not found` |
| 回滚到删除记录 | 先 delete 再回滚到其 delete 版本 | 400 `invalid rollback target` |

```bash
pkill -f "mini-nacos server"; sleep 1   # 本节结束清理
```

---

## 4. WebSocket 推送与 SDK

### 4.1 订阅者 + 热更新

```bash
./bin/mini-nacos server --port 18848 --data-dir /tmp/m2test --log-level info &
go run ./examples/subscriber --addr 127.0.0.1:18848 --data-id app.yaml --service order-svc
```

按序观察（订阅者窗口持续输出单行事件）：

| 步骤 | 命令（新终端） | 订阅者预期输出 |
|---|---|---|
| ① 发布 v1 | `./bin/mini-nacos config publish --server 127.0.0.1:18848 --data-id app.yaml --content a` | `CONFIG app.yaml digest=… len=1` |
| ② 热更新 | content 改为 `bb` | `… len=2`（秒级到达） |
| ③ 实例上线 ×2 | curl 注册两个 order-svc 实例 | `SERVICE order-svc count=1` → `count=2` |
| ④ 实例下线 | 停止心跳等摘除（或手动 DELETE） | `SERVICE order-svc count=…` 递减 |
| ⑤ 断线重连 | `pkill -f "mini-nacos server"` 后用**同 data-dir** 重启 | 订阅者自动重连；发布 `ccc` 后输出 `len=3` |

### 4.2 重启恢复（服务端视角）

第 ⑤ 步重启后：`./bin/mini-nacos config get ... --data-id app.yaml` 输出 `ccc`——配置经 WAL 恢复；实例表重放后由 TTL 自愈。

---

## 5. 三节点集群

### 5.1 启动（三个终端或一条命令）

```bash
M="n1=127.0.0.1:18871,n2=127.0.0.1:18872,n3=127.0.0.1:18873"
for i in 1 2 3; do
  ./bin/mini-nacos server --port 1887$i --data-dir /tmp/c-n$i --node n$i --cluster "$M" \
    --lease-ttl 2s --evict-after 4s --check-every 200ms --log-level info > /tmp/c-n$i.log 2>&1 &
done
sleep 3
for i in 1 2 3; do ./bin/mini-nacos status --server 127.0.0.1:1887$i; echo; done
```

**预期**：恰有一个节点 `state: leader`，其余 `follower` 且 `leaderId` 指向它；三者 term 相同。

### 5.2 Follower 写转发

```bash
# 记下 leader 端口 LP，挑一个 follower 端口 FP（下例假设 18872 是 follower）
curl -s -X POST localhost:18872/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"svc","ip":"10.0.0.1","port":8080}'        # 预期 {"ok":true}（被代理到 Leader）
sleep 1
curl -s 'localhost:18873/v1/ns/instance/list?serviceName=svc'   # 任意第三节点可查（日志已复制）
```

### 5.3 kill Leader → 自动换主

```bash
LP=<当前 leader 端口>
kill $(lsof -ti tcp:$LP -sTCP:LISTEN)
sleep 3
for i in 1 2 3; do ./bin/mini-nacos status --server 127.0.0.1:1887$i; echo; done
# 预期：另一节点成为 leader（term +1）；对任意节点写请求恢复成功
curl -s -X POST localhost:18871/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"svc","ip":"10.0.0.9","port":9090}'         # 预期 {"ok":true}
```

### 5.4 旧 Leader 重启追平

```bash
# 用原 LP 端口与原 data-dir 重启该节点；等 3 秒
./bin/mini-nacos status --server 127.0.0.1:$LP                   # 预期 state:follower
curl -s "localhost:$LP/v1/cs/config?dataId=app.yaml" 2>/dev/null || true
curl -s "localhost:$LP/v1/ns/instance/list?serviceName=svc"      # 预期能查到（日志已追平）
```

---

## 6. 认证（--auth）

```bash
./bin/mini-nacos server --port 18884 --data-dir /tmp/authtest --auth=true --log-level info > /tmp/authtest.log 2>&1 &
grep -o 'bootstrapToken[^,]*' /tmp/authtest.log    # 取一次性 token（形如 bootstrapToken":"ab12…）
```

| 步骤 | 命令 | 预期 |
|---|---|---|
| ① 无 token | `curl -s -o /dev/null -w '%{http_code}\n' localhost:18884/v1/ns/service/list` | `401` |
| ② healthz 豁免 | 同上改路径 /healthz | `200` |
| ③ 建 admin | `./bin/mini-nacos user init --server 127.0.0.1:18884 --bootstrap-token <token> --username admin --password secret123` | 成功 |
| ④ token 复用 | 再执行一次 ③ | 401（bootstrap token 一次性） |
| ⑤ 登录 | `curl -s -X POST localhost:18884/v1/auth/login -H 'Content-Type: application/json' -d '{"username":"admin","password":"secret123"}'` | 返回 `{"token":"…",…}` |
| ⑥ admin 写 | `TOKEN=<上一步 token>；curl -s -o /dev/null -w '%{http_code}\n' -X POST localhost:18884/v1/ns/instance -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"serviceName":"s","ip":"10.0.0.1","port":8080}'` | `200` |
| ⑦ 建 reader | `./bin/mini-nacos user create --server 127.0.0.1:18884 --token $TOKEN --username r1 --password secret123 --role reader` 后登录 r1 拿 RT | — |
| ⑧ reader 读 | GET service/list 带 RT | `200` |
| ⑨ reader 写 | ⑥ 换 RT | `403` |
| ⑩ 错密码 | ⑤ 改 password=bad | `401` |

> WS 鉴权走 `ws://…/ws?token=<JWT>` 查询参数；SDK 用 `mininacos.WithToken(jwt)` 即可同时覆盖 HTTP Bearer 与 WS token（单测 `TestWithToken*` 覆盖）。手动验证：无 token 的 /ws 升级请求返回 401。

---

## 7. 灰度发布

接第 5 节的集群或单机均可（下例单机 18848，无 auth）。

```bash
./bin/mini-nacos config publish --server 127.0.0.1:18848 --data-id gray.yaml --content 'v1'
go run ./examples/subscriber --addr 127.0.0.1:18848 --data-id gray.yaml --service none-svc &
```

| 步骤 | 命令 | 预期 |
|---|---|---|
| ① 白名单不含本机 | `./bin/mini-nacos config beta --server 127.0.0.1:18848 --data-id gray.yaml --content 'beta9' --ips 10.9.9.9` | 订阅者收到 `len=2`（仍是正式版 v1） |
| ② 白名单含本机 | 同上 `--ips 127.0.0.1` | 订阅者收到 `len=5`（beta9） |
| ③ REST 全貌 | `curl -s 'localhost:18848/v1/cs/config?dataId=gray.yaml'` | content 为 v1，附带 gray 元信息（运维可见全貌） |
| ④ 放弃 beta | `./bin/mini-nacos config beta-abandon --server 127.0.0.1:18848 --data-id gray.yaml` | 白名单订阅者推回 v1（len=2） |
| ⑤ 再 beta + 转正 | beta（127.0.0.1）→ `config beta-release` | 全员收到新正式版 beta 内容 |

---

## 8. M4：可观测与线性一致读

### 8.1 /metrics（Prometheus 文本格式）

任一模式的服务端均可（下例单机 18848）：

```bash
./bin/mini-nacos server --port 18848 --data-dir /tmp/m4test --log-level info &
curl -s localhost:18848/metrics | grep -E '^# TYPE|^mini_nacos' | head -20
```

**预期**：`Content-Type: text/plain; version=0.0.4`；注册若干请求后能看到：

| 指标 | 含义 |
|---|---|
| `mini_nacos_http_requests_total{code,method,path}` | HTTP 请求计数（/metrics 抓取自身不计入） |
| `mini_nacos_ws_connections` / `mini_nacos_ws_frames_total{dir}` | WS 连接数 gauge / 帧计数（跑 examples/subscriber 时 >0） |
| `mini_nacos_naming_instances` / `mini_nacos_config_total` | 业务量 gauge（bootstrap 每 5s 采集，注册/发布后约 5s 生效） |
| `mini_nacos_raft_term/commit_index/applied_index` | 仅集群模式 |
| `mini_nacos_readindex_requests_total{result}` | 线性一致读路径（result=linearizable\|local） |

### 8.2 线性一致读（X-Mini-Nacos-Read 头）

```bash
curl -si 'localhost:18848/v1/ns/instance/list?serviceName=order-svc' | grep -i x-mini-nacos-read
# 单机预期：X-Mini-Nacos-Read: linearizable（standalone 同步 Apply，天然线性一致）
```

集群（接 §5 的三节点）：Leader 节点返回 `linearizable`；Follower 节点返回 `local`（本地
最终一致读，诚实降级而非错误）：

```bash
for i in 1 2 3; do curl -si "localhost:1887$i/v1/ns/instance/list?serviceName=svc" | grep -i x-mini-nacos-read; done
# 预期：恰好 1 个 linearizable（leader），2 个 local（follower）
```

### 8.3 SDK 鉴权与多地址（对照代码）

- `mininacos.WithToken(jwt)`：HTTP 注入 `Authorization: Bearer`，WS 拨号带 `?token=`（§6 auth 服务端可联测）。
- `mininacos.WithBackupServers(addrB,…)`：主地址网络错误或 503 时自动换机重试一次（写操作幂等，安全）。
- 两者均已由 sdk 单测覆盖（`TestWithToken*`、`TestFailover*`），如需手测可参考 `examples/demo` 改造。

```bash
pkill -f "mini-nacos server"; sleep 1   # 本节结束清理
```

---

## 9. M5：命名空间、订阅查询、导入导出与控制台

### 9.1 命名空间管理

接 §3.1 的单机（18848）：

```bash
./bin/mini-nacos namespace create --server 127.0.0.1:18848 --namespace prod --name 生产 --description demo
./bin/mini-nacos namespace list    --server 127.0.0.1:18848
./bin/mini-nacos namespace delete  --server 127.0.0.1:18848 --namespace prod
```

| 步骤 | 预期 |
|---|---|
| ① create 后 list | 两行：`public … (implicit)` 与 `prod 生产 demo`，total 2 |
| ② 重复 create 同名 | 成功（upsert 语义，更新 name/description） |
| ③ prod 下发布配置后 delete | 400 `still has … configs`（引用守卫） |
| ④ 清空配置后 delete | 成功；list 回到 total 1 |
| ⑤ create/delete `public` | 均 400（隐式命名空间不可创建/删除） |
| ⑥ delete 未知 namespace | 404 |
| ⑦ 鉴权开启时（接 §6）非 admin 操作 | 403（创建/删除为 admin 专属；list 为 reader+） |

### 9.2 订阅关系查询

```bash
go run ./examples/subscriber --addr 127.0.0.1:18848 --data-id app.yaml --service order-svc &
curl -s localhost:18848/v1/operator/subscriptions | python3 -m json.tool | head -20
```

**预期**：`configCount ≥ 1` 且 configs 里能看到 `app.yaml` 的订阅者（`clients` 含
`remoteIP: 127.0.0.1`）；services 里出现 `order-svc`（需先有实例或直接订阅即可）。

### 9.3 配置导入导出（单命名空间）

```bash
./bin/mini-nacos config export --server 127.0.0.1:18848 --namespace public --file /tmp/dump.json
./bin/mini-nacos config delete --server 127.0.0.1:18848 --data-id app.yaml
./bin/mini-nacos config import --server 127.0.0.1:18848 --namespace public --file /tmp/dump.json
./bin/mini-nacos config import --server 127.0.0.1:18848 --namespace public --file /tmp/dump.json   # 再来一次
```

**预期**：第一次 import `imported N, skipped 0`，被删配置恢复；第二次同文件
`skipped N`（同 digest 跳过、不产生新历史记录）。export 不带 `--namespace` 直接 400。

### 9.4 Web 控制台（只读）

```bash
make console && make build        # 首次需要；之后直接 make build 即可
./bin/mini-nacos server --port 18848 --data-dir /tmp/m5ui --log-level info &
open http://localhost:8848/
```

| 页面 | 检查点 |
|---|---|
| 概览 | 节点 nodeId/state 徽标、term/commitIndex、服务/配置/订阅计数 |
| 服务 | 切命名空间 → 服务表 → 点击行看实例表（healthy 徽标、weight、metadata 标签） |
| 配置 | 切命名空间 → 配置表 → 点击行：内容视图 + 历史版本列表（含 M4 回滚目标 version） |
| 订阅 | 两张表与 §9.2 的 JSON 一致 |
| 命名空间 | §9.1 的列表（implicit 徽标） |
| 鉴权联动 | `--auth` 启动：首次进入跳登录页；§6 的 admin 登录后各页正常；登出清 token |

SPA 前端路由（如直接刷 `/services`）返回 index.html 由服务端回退保证（单测
`TestConsoleStatic` 覆盖）。控制台构建产物（frontend/dist）随仓库提交，`make build`
开箱即得；改动前端后需 `make console && make build` 重新构建并提交。

```bash
pkill -f "mini-nacos server"; sleep 1   # 本节结束清理
```

---

## 10. M6：服务元数据、权重热调与持久实例探测

接 §3.1 的单机（18848）。探测观察用快速参数启动：

```bash
./bin/mini-nacos server --port 18848 --data-dir /tmp/m6test \
  --probe-interval 1s --probe-timeout 500ms --probe-unhealthy-after 2 --log-level info &
```

### 10.1 服务级元数据与防雪崩

```bash
curl -s -X POST localhost:18848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8081}' > /dev/null
curl -s -X POST localhost:18848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.2","port":8082}' > /dev/null
./bin/mini-nacos service update --server 127.0.0.1:18848 --service order-svc --protect-threshold 0.5
./bin/mini-nacos service get    --server 127.0.0.1:18848 --service order-svc
```

| 步骤 | 预期 |
|---|---|
| ① service get | `protectThreshold 0.50`，instances 2 (healthy 2) |
| ② 停止心跳等 16 秒（两实例都变不健康，ratio 0 < 0.5） | `instance/list?healthyOnly=true` 仍返回 **2 条**（防雪崩：宁给不健康实例也不给空列表） |
| ③ threshold 改回 0（`--protect-threshold 0`）后重查 | healthyOnly 返回 0 条 |

### 10.2 权重热调

```bash
./bin/mini-nacos service weight --server 127.0.0.1:18848 --service order-svc --ip 10.0.0.1 --port 8081 --weight 3
./bin/mini-nacos service instances --server 127.0.0.1:18848 --service order-svc
```

**预期**：8081 的 weight=3.0 无需重注册；若有订阅者（examples/subscriber 或 demo），推送立即到达、Picker 加权轮询比例随之变化。未知实例 404、weight 越界 400。

### 10.3 持久实例与服务端探测

```bash
# http 探测：指向一个真实存活 的 HTTP 端口（这里借用本机 8848 的控制台）
curl -s -X POST localhost:18848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"db-svc","ip":"127.0.0.1","port":8848,"persistent":true,"probe":"http"}'
# tcp 探测：指向必然拒绝的端口
curl -s -X POST localhost:18848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"db-svc","ip":"127.0.0.1","port":1,"persistent":true}'
./bin/mini-nacos service instances --server 127.0.0.1:18848 --service db-svc
```

| 步骤 | 预期 |
|---|---|
| ① 注册后立即查询 | 两条都 UP（探测尚未判死） |
| ② 等 ~2-3 秒（interval 1s × after 2） | 127.0.0.1:1 变 **DOWN**（连续探测失败 → MarkUnhealthy 经 Raft）；8848 保持 UP |
| ③ 持久实例不心跳也不摘除 | 等 35 秒后仍在列表（区别于临时实例的 30s TTL 摘除） |
| ④ 对持久实例发 beat | `{"ok":true}`（no-op，兼容 SDK 心跳循环） |
| ⑤ 健康翻转有推送 | 订阅者收到 db-svc 的 count/健康变化 |
| ⑥ `service get db-svc` | persistent 2 |

---

## 11. M7：TLS、请求级 Trace 与限流（契约化，默认关闭）

默认行为与 M6 完全一致（tls off、无限流；trace 恒开但只是多一个响应头）。以下用快速参数验证：

```bash
./bin/mini-nacos server --port 18848 --data-dir /tmp/m7test --tls dev --rate-limit 3 --log-level info &
```

### 11.1 TLS（契约：`internal/tlsconf.Source`，dev 自签 / 文件证书可替换）

| 步骤 | 命令 | 预期 |
|---|---|---|
| ① 证书导出 | `ls /tmp/m7test/dev-cert.pem` | 存在；日志有 `tls enabled (dev self-signed; export for clients)` |
| ② CLI 信任访问 | `./bin/mini-nacos status --server 127.0.0.1:18848 --tls --tls-ca /tmp/m7test/dev-cert.pem` | 正常输出（**证书校验强制**，无跳过校验开关） |
| ③ 缺 CA 拒绝 | 上例去掉 `--tls-ca` | 报错 `--tls requires --tls-ca` |
| ④ 明文失败 | `curl -s http://localhost:18848/healthz` | 400（"Client sent an HTTP request to an HTTPS server"） |
| ⑤ 文件模式 | `--tls file --tls-cert c.pem --tls-key k.pem` | 等效；缺文件启动报错 |
| ⑥ SDK | `WithTLSClient(&tls.Config{RootCAs: 加载 dev-cert.pem 的池})` | https 注册 + wss 推送可用 |
| ⑦ wss | 浏览器/console 访问 `https://localhost:18848/`（自签告警接受后） | 控制台正常（含 /ws over TLS） |

### 11.2 请求级 Trace（契约：`internal/tracing.Tracer`，默认 X-Trace-Id + 随机 hex）

| 步骤 | 命令 | 预期 |
|---|---|---|
| ① 自动生成 | `curl -skI https://localhost:18848/healthz \| grep -i x-trace-id` | 32 位 hex |
| ② 透传回显 | 上例加 `-H 'X-Trace-Id: my-trace-123'` | 回显 `my-trace-123` |
| ③ 日志串联 | `grep -o '"trace_id":"[a-f0-9]*"' /tmp/m7test/*.log \| head -1` | 服务端每条 http 日志带 trace_id |
| ④ 非法头重生成 | 头带 100 个字符 | 回显新的 32 位 hex（清洗规则：≤64、可打印） |

### 11.3 每 IP 限流（契约：`internal/ratelimit.Limiter`，Noop/全局桶/每 IP 桶可替换）

| 步骤 | 命令 | 预期 |
|---|---|---|
| ① 超限 429 | `for i in 1..6; curl -sk https://localhost:18848/v1/namespace/list` | 前 3 个 200，之后 429 + `Retry-After: 1` |
| ② 豁免 | healthz 连发 8 个 | 全 200（`/raft/*`、`/healthz` 不限流——节点 RPC 不能被限流拖垮） |
| ③ 关闭 | `--rate-limit 0`（默认） | 全放行，行为与 M6 一致 |
| ④ burst | `--rate-limit 10 --rate-burst 50` | 突发 50 后进入匀速 10/s |

```bash
pkill -f "mini-nacos server"; sleep 1   # 本节结束清理
```

---

## 12. M8：JWT 主动吊销与 SDK 容灾快照

### 12.1 token 吊销（design-m8 §2）

接 §6 的 auth 服务端（18884，admin/admin 口令按 §6 流程自建）：

```bash
TOKEN=<某用户登录后的 JWT>
curl -s -X POST localhost:18884/v1/auth/token/revoke -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d "{\"token\":\"$TOKEN\"}"
curl -s -o /dev/null -w '%{http_code}\n' localhost:18884/v1/ns/service/list -H "Authorization: Bearer $TOKEN"
```

| 步骤 | 预期 |
|---|---|
| ① 本人自吊销 | `{"ok":true}`；随后原 token 请求 **401** `token revoked` |
| ② 重新登录 | 新 token 可用（每次登录 jti 不同） |
| ③ 越权 | operator 吊销他人 token → 403 |
| ④ admin 吊销任意 | 200 且目标 token 立即 401 |
| ⑤ 删除用户 | 其存量 token 立即 401（iat 水位，无需逐个吊销） |
| ⑥ 删除后重建同名用户 | 新 token 可用；**旧 token 仍 401**（水位只前进，防复活） |

### 12.2 SDK 容灾快照（design-m8 §1）

```bash
./bin/mini-nacos server --port 18848 --data-dir /tmp/m8test --log-level info &
# 订阅并落盘快照
go run ./examples/subscriber --addr 127.0.0.1:18848 --data-id app.yaml --service order-svc &  # 示例不含容灾时可用 demo 程序验证
ls -la /tmp/failover/mininacos-failover.json   # WithFailoverCache 目录下的快照（0600）
pkill -f "mini-nacos server"                    # 服务端全挂
```

验证要点（以 `examples/config-holder` 改造 `WithFailoverCache("./fo-cache")` 为例）：
服务端停止后**重启进程**，`NewClient` 不再报错（降级启动），`Listen` 立即收到
`FromCache=true` 的最后已知配置、Picker 仍能按最后已知实例列表返回；服务端重启后
自动重连，发布新值照常推送追平。

---

## 13. 进阶（可选）

- **WAL 半写恢复**：kill -9 server 后向 `data/wal/*.log` 末尾追加半行 JSON 再启动 → 正常恢复且该行被截断（单测 `TestLogStore_TornTail` 覆盖；手动复现：`echo -n '{"index":99' >> data/wal/00000001.log`）。
- **中部损坏拒启**：把日志第 2 行改坏（保留第 3 行完好）再启动 → 报 `middle corruption` 拒绝启动。
- **快照与慢消费者**：触发条件分别是写入 1 万条与订阅者停读 256 帧，手动构造成本高，由 `TestRaft_Snapshot*` / `TestConn_SlowConsumer` 覆盖，此处不手测。

## 14. 覆盖对照表

| 功能 | 自动化 | 手动章节 |
|---|---|---|
| 注册/心跳/TTL/幂等 | naming 单测 + accept-m1 | §3.2 |
| 配置 CRUD 与持久化 | configsvc/server 单测 + accept-m1 | §3.3 |
| 配置历史与回滚 | configsvc 单测 + server 端点测试 | §3.3 |
| WS 推送/热更新/重连 | ws/sdk 单测 + accept-m2 | §4 |
| 集群选主/转发/换主/追平 | raft 单测 + TestM3 全栈 + accept-m3 | §5 |
| 认证与角色 | authsvc/server 单测 | §6 |
| JWT 吊销 | authsvc/server 单测（黑名单/水位/快照 v2） | §12.1 |
| SDK 鉴权与多地址 | sdk 单测 | §6/§8.3 |
| SDK 容灾快照 | sdk 单测（播种/落盘/降级启动） | §12.2 |
| 灰度 | configsvc/ws 单测 + accept-m3 | §7 |
| /metrics 与线性一致读 | metrics/server 单测 | §8 |
| 命名空间/订阅/导入导出 | nssvc/server 单测 | §9.1–9.3 |
| Web 控制台 | server 静态回退单测 + 前端 build | §9.4 |
| 服务元数据/防雪崩/权重热调 | naming/server 单测 | §10.1–10.2 |
| 持久实例/服务端探测 | naming prober 单测 + server 单测 | §10.3 |
| TLS/trace/限流 | tlsconf/tracing/ratelimit/server/sdk 单测 | §11 |
| 存储边界 | storage 单测 | §13 |

## 15. 常见问题

| 现象 | 处置 |
|---|---|
| 端口被占 | `pkill -f "mini-nacos server"`；accept-m3 已内置预清 |
| 集群一直无 leader | 检查三节点 `--cluster` 字符串完全一致、`--node` 在成员表内 |
| 订阅者无输出 | 确认 server 日志无 error；`len=` 行需发布后才出现（订阅时配置可能为空） |
| 忘记 token | `MININACOS_TOKEN` 环境变量与 `--token` 等价；重置用户表需清 data-dir（含 auth-secret） |
