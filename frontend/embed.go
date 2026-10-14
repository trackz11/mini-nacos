// Package frontend 通过 go:embed 把控制台构建产物（frontend/dist）打进单一二进制
// （design-m5 §3.1）。dist 仅提交占位 index.html；真实产物由 `make console`
// （npm ci && npm run build）生成，其余文件由 .gitignore 排除。
package frontend

import (
	"embed"
	"io/fs"
)

// distFS 嵌入 dist 全部内容；占位页保证无 Node 环境时 `make build` 仍可编译运行。
//
//go:embed all:dist
var distFS embed.FS

// Dist 返回控制台静态文件系统（根对准 dist/，路径如 index.html、assets/x.js）。
func Dist() fs.FS {
	sub, err := fs.Sub(distFS, "dist")
	if err != nil {
		panic("frontend: embed dist: " + err.Error()) // 静态 embed，不可失败
	}
	return sub
}
