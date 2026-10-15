package mininacos

import (
	"fmt"
	"log"
	"os"
)

// sdkLogger SDK 内部统一日志器：标准库 log + Lshortfile，输出行形如
//
//	2026/10/16 15:04:05 facade.go:142: <消息>
//
// file:line 前缀标识日志来源文件，IDE 控制台（Goland/VS Code）可直接点击跳转。
var sdkLogger = log.New(os.Stderr, "", log.LstdFlags|log.Lshortfile)

// logf 记录一条 SDK 日志；calldepth=2 使 file:line 指向 logf 的调用方而非本函数。
func logf(format string, args ...any) {
	_ = sdkLogger.Output(2, fmt.Sprintf(format, args...))
}
