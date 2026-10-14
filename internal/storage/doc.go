// Package storage 提供 JSONL 格式的 WAL（规格 §6）：单文件追加写、不滚动；
// 启动时重放恢复 lastIndex，尾部半写截断，中部损坏拒绝启动。
package storage
