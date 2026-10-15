# 常见问题（FAQ）

排障速查。更系统的验收预期见 [TESTING](TESTING.md)；架构原因见 [architecture](dev/architecture.md)。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.0 | 2026-10-15 | zelin | 初版（自 TESTING §常见问题 扩充） |

## 启动与部署

**Q：端口被占 / accept-m3 反复失败？**
残留进程占着端口。`pkill -f "mini-nacos server"; sleep 1`（验收脚本已内置预清）。

**Q：`--auth` 报 `invalid auth "--log-level"`？**
`--auth` 是字符串型 flag，必须写 `--auth=true`（或放在参数末尾带值）。

**Q：集群一直选不出 leader？**
检查三节点 `--cluster` 字符串完全一致、`--node` 在成员表内、端口互通。容忍秒级选举窗口（1~1.5s 随机超时）。

**Q：make build 后控制台显示"尚未构建"？**
dist 产物随仓库提交，正常不会出现；若前端改动过需 `make console && make build`。

## 服务发现

**Q：实例注册后 30 秒消失了？**
它是临时实例且没有心跳（curl 注册的都这样）。要么用 SDK（自动心跳），要么注册为 `persistent:true`（服务端探测保活）。

**Q：healthyOnly=true 却返回了不健康实例？**
protectThreshold 防雪崩生效：健康占比低于阈值时故意返回全部。`service get` 看当前阈值，不需要就 `service update --protect-threshold 0`。

**Q：Follower 上查到旧数据？**
Follower 读是本地最终一致（响应头 `X-Mini-Nacos-Read: local`）。需要强一致读请打 Leader。

**Q：持久实例显示 DOWN 但目标明明活着？**
探测方式不匹配：`probe:"http"` 要求 GET 返回 <400；TCP 只测连通。也检查 `--probe-timeout` 是否小于目标响应时间。

## 配置中心

**Q：发布后订阅者没收到推送？**
内容没变（digest 相同）就是 no-op——这是预期行为。确认订阅关系：`GET /v1/operator/subscriptions`。订阅者卡死会被断开（慢消费者），靠重连重放补齐。

**Q：回滚后历史多了两条？**
回滚本身是一次发布，会记录历史——回滚也可再回滚。

**Q：灰度发布了，白名单外的机器也收到新内容？**
灰度按**连接来源 IP** 判定。经过代理/LB 转发时服务端看到的是代理 IP——把代理出口 IP 加进白名单，或直连服务端。

## 鉴权与安全

**Q：token 泄露怎么办？**
`POST /v1/auth/token/revoke {"token":…}`（本人或 admin）；整个账号出问题直接删除用户（其全部存量 token 立即失效）。

**Q：改了用户权限，旧 token 怎么还按旧权限生效？**
权限在签发时冻结于 claims。删除重建该用户（新 token 新权限，旧 token 水位拦截）。

**Q：CLI 用 `--tls` 报错？**
必须同时给 `--tls-ca`（服务端 `--tls dev` 导出的 `data/dev-cert.pem` 或你的 CA）。不提供跳过校验的开关。

**Q：CLI 报 429？**
触发了 `--rate-limit` 限流（每 IP）。调大或关闭；`/healthz` 与 `/raft/*` 恒不受限。

## SDK

**Q：NewClient 在服务端全挂时报错？**
默认语义如此。开启 `WithFailoverCache(dir)` 即可降级启动（用本地快照的最后已知值）。

**Q：SDK 心跳 404 导致反复重注册？**
服务端实例被摘（服务端重启/淘汰）后的自愈机制，一次即恢复，属预期。持久实例收到 beat 是 no-op，不会触发。

**Q：进程退出后实例还挂在线上？**
`Close()` 尽力注销（500ms 上限）。被强杀（kill -9）来不及注销的，TTL 会在 evict-after 内收敛。
