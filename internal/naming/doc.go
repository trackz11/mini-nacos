// Package naming 实现服务注册表、心跳租约巡检与变更事件（规格 §7）。
//
// 本包实现 consensus.StateMachine：一切内存变更只能经 Apply（幂等，§7.2 矩阵），
// 唯一调用方是一致性层（单写者）。lease 巡检发现租约到期也不直接改内存，
// 只产生 MarkUnhealthy/Evict 命令走同一条 Propose 通道。
package naming
