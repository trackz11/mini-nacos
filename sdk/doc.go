// Package sdk 提供 mini-nacos 的 Go 客户端 SDK（M2）。
// 分层：mininacos 门面 → session 会话层 → transport 传输层。
// SDK 只依赖公开 HTTP/WS 协议，永不 import internal/**（design-m2 §2/§8）。
package sdk
