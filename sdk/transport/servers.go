package transport

import (
	"strings"
	"sync"
)

// Servers 多服务端地址轮换器：当前地址失败后由调用方 Rotate 切到下一个（环形）。
type Servers struct {
	mu    sync.Mutex
	addrs []string
	cur   int
}

// NewServers 构造地址轮换器：primary 恒在首位（至少保留 primary），backups 过滤空串后追加。
func NewServers(primary string, backups ...string) *Servers {
	addrs := make([]string, 0, 1+len(backups))
	addrs = append(addrs, primary)
	for _, a := range backups {
		if a = strings.TrimSpace(a); a != "" {
			addrs = append(addrs, a)
		}
	}
	return &Servers{addrs: addrs}
}

// Current 返回当前地址。
func (s *Servers) Current() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addrs[s.cur]
}

// Rotate 前进到下一个地址（环形），返回新的当前地址。
func (s *Servers) Rotate() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cur = (s.cur + 1) % len(s.addrs)
	return s.addrs[s.cur]
}

// Len 返回地址个数。
func (s *Servers) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.addrs)
}
