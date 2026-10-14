# mini-nacos M6 技术方案：服务级元数据/权重热调 + 持久实例/服务端探测

版本 v1.0（2026-10-15）。对标 Nacos 服务发现的两块补齐：protectThreshold 防雪崩与
权重热调（不重注册）；持久实例 + 服务端 TCP/HTTP 主动探测。全部沿用「新命令 + 状态机
字段 + 端点」路径，不引入新依赖。

## 1. 服务级元数据 + 权重热调

### 1.1 数据模型

```
registry
 ├─ instances map[key]*Instance        // 现状不变；Instance 新增见 §2
 └─ services  map["ns#svc"]*ServiceInfo // 新：服务维度信息（首次注册隐式创建，默认值）

ServiceInfo{Namespace, ServiceName, ProtectThreshold float64, Metadata map[string]string}
```

新命令（Router → naming 状态机）：

| 命令 | payload | Apply 幂等语义 |
|---|---|---|
| `CmdUpdateService` | `UpdateServicePayload{Info}` | upsert：不存在→建；threshold+metadata 全同→no-op；否则覆盖（不触发实例推送） |
| `CmdUpdateInstanceWeight` | `UpdateWeightPayload{Key, Weight}` | 实例存在→设 Weight，Changed→推送（订阅端 WRR 立即生效）；不存在→no-op |

### 1.2 protectThreshold 防雪崩（Nacos 语义）

`GET /v1/ns/instance/list?healthyOnly=true` 时：若该服务健康占比 **< ProtectThreshold**
（默认 0），**忽略 healthyOnly 过滤、返回全部实例**——宁可把流量分到不健康实例，也不让
上游拿不到实例引发雪崩。healthyOnly=false 的查询不受影响。

```
healthyOnly=true ──► healthyRatio = healthyCount/count
                      ratio >= threshold ──► 过滤（现状）
                      ratio <  threshold ──► 返回全部（防雪崩）
```

### 1.3 API 与 CLI

| 方法 | 路径 | 说明 |
|---|---|---|
| PUT | `/v1/ns/service` | body `{namespace, serviceName, protectThreshold?, metadata?}`，缺省字段保留现值 |
| GET | `/v1/ns/service?namespace&serviceName` | 服务信息 + 实例计数（未知服务 404） |
| PUT | `/v1/ns/instance/weight` | body `{namespace, serviceName, ip, port, weight}` |

CLI：`service get` / `service update --protect-threshold 0.5 [--metadata k=v,…]` /
`service weight --service --ip --port --weight 1.5`。

## 2. 持久实例 + 服务端健康探测

### 2.1 实例类型

Instance 新增 `Persistent bool`（json `persistent`，**零值 = 临时实例**——旧快照/旧请求
天然兼容）与 `Probe string`（`"tcp"` 缺省 / `"http"`）。注册请求对应增加 `persistent`、
`probe` 字段。

| | 临时实例（现状） | 持久实例 |
|---|---|---|
| 保活 | 客户端心跳（TTL 15s/30s 摘除） | 无需心跳，注册后长存 |
| 健康 | 心跳续约 + TTL 巡检翻转 | **服务端探测**翻转 |
| 摘除 | TTL Evict / 主动注销 | 仅主动注销 |
| Beat | 续约 | no-op 返回 OK（SDK 心跳循环兼容，不触发 404 重注册） |

Apply 矩阵增补：Register 且 Persistent → **不建租约**；Evict 落到持久实例 → no-op。

### 2.2 探测器（leader-only，与 lease 巡检同模式）

```
每 ProbeInterval（默认 5s，仅 Leader 执行）：
  for inst in registry.persistentInstances():
    ok = probe(inst)                     // tcp: DialTimeout(ip:port)
                                         // http: GET http://ip:port/，<400 视为健康
    ok   → fails=0；若 !Healthy → Propose(MarkHealthy{reason:"probe"})
    !ok  → fails++；fails ≥ UnhealthyAfter(默认 3) 且 Healthy → Propose(MarkUnhealthy{reason:"probe"})
```

- 探测结果源于真实网络状态，经 Propose 进 Raft——**Apply 侧仍全确定**（与 TTL 翻转同构）；
  连续失败计数只存探测器内存，重启清零重新收敛。
- 领导权切换：`SetProbeEnabled` 随 OnLeaderChange 启停（standalone 恒开）。
- 健康翻转走既有 MarkHealthy/MarkUnhealthy 命令 → 变更事件 → WS 推送，订阅端零改动。

### 2.3 配置

`--probe-interval 5s` / `--probe-timeout 2s` / `--probe-unhealthy-after 3`
（env：MININACOS_PROBE_INTERVAL/TIMEOUT/UNHEALTHY_AFTER），挂进 HeartbeatConfig 随
naming.New 下发，签名不变。

## 3. 快照兼容

naming 快照升级为 v2 对象 `{instances, services}`；RestoreData 按 JSON 首字节区分
（`[` = 旧数组格式，services 重建为默认值）。Instance 新增字段随 v2 序列化，旧快照
反序列化零值即兼容（persistent=false 临时实例）。

## 4. 验收

- naming 单测：UpdateService/UpdateWeight 幂等矩阵、protectThreshold 过滤分支、
  持久实例注册不建租约 + Evict no-op + Beat no-op、探测器翻转（httptest 活/死目标）、
  快照 v2 往返 + 旧格式兼容。
- server 单测：PUT service / weight / GET service 端点。
- 手动：快速探测参数起服务，注册 http 探测实例（指向本机 8848 /healthz 的假实例）与
  死端口实例，观察健康翻转与防雪崩查询；权重热调后订阅端 WRR 变化。
