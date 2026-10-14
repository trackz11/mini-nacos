package consensus

import "fmt"

// Router 把已提交命令按类型分发给对应业务状态机；自身实现 StateMachine，
// 由一致性层驱动（design-m2 §4.2）。naming 与 configsvc 共用一条 WAL 日志，
// 恢复顺序由 index 天然保证。
type Router struct {
	handlers map[CommandType]StateMachine
}

func NewRouter() *Router {
	return &Router{handlers: map[CommandType]StateMachine{}}
}

// Register 登记命令类型的处理状态机；新命令必须同步登记，
// 否则 Apply 返回错误、standalone 会 fail-fast panic（§10 守则 3）。
func (r *Router) Register(ct CommandType, sm StateMachine) {
	r.handlers[ct] = sm
}

// Apply 按命令类型分发；Noop 由一致性层产生、直接消化；未知类型返回错误。
func (r *Router) Apply(cmd Command) error {
	if cmd.Type == CmdNoop {
		return nil
	}
	sm, ok := r.handlers[cmd.Type]
	if !ok {
		return fmt.Errorf("consensus: no state machine registered for command %q", cmd.Type)
	}
	return sm.Apply(cmd)
}

// replayAware 由需要抑制重放期事件的业务状态机实现（naming.Service、configsvc.Service）。
type replayAware interface {
	BeginReplay()
	EndReplay()
}

// BeginReplay/EndReplay 转发给所有实现了该接口的子状态机；
// Router 自身也实现它们，供 standalone 重放钩子统一调用。
func (r *Router) BeginReplay() {
	for _, sm := range r.handlers {
		if ra, ok := sm.(replayAware); ok {
			ra.BeginReplay()
		}
	}
}

func (r *Router) EndReplay() {
	for _, sm := range r.handlers {
		if ra, ok := sm.(replayAware); ok {
			ra.EndReplay()
		}
	}
}
