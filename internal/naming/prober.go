package naming

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/trackz11/mini-nacos/internal/consensus"
)

// 探测参数默认值（design-m6 §2.2/§2.3）。
const (
	defaultProbeInterval       = 5 * time.Second
	defaultProbeTimeout        = 2 * time.Second
	defaultProbeUnhealthyAfter = 3
)

// ProbeConfig 探测参数（随 HeartbeatConfig 下发，零值取默认 5s/2s/3）。
type ProbeConfig struct {
	Interval       time.Duration // 探测周期
	Timeout        time.Duration // 单次探测超时
	UnhealthyAfter int           // 连续失败多少轮判不健康
}

// prober 持久实例探测器（leader-only，与 lease 巡检同模式，design-m6 §2.2）。
// 探测结果源于真实网络状态，健康翻转只产生命令走 Propose——Apply 侧仍全确定
// （与 TTL 翻转同构）；连续失败计数只存本进程内存，重启清零重新收敛。
type prober struct {
	mu     sync.Mutex // 守护 cfg / fails / client 指针
	cfg    ProbeConfig
	fails  map[InstanceKey]int
	client *http.Client // Timeout=cfg.Timeout，全包复用一个

	reg     *registry // 只读访问持久实例与健康态
	propose func(ctx context.Context, cmd consensus.Command) error
	enabled atomic.Bool // 集群模式随领导权启停；standalone 由调用方保持开启

	startOnce sync.Once
	cancel    context.CancelFunc
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func newProber(cfg ProbeConfig, reg *registry, propose func(context.Context, consensus.Command) error) *prober {
	p := &prober{
		cfg:     cfg,
		fails:   map[InstanceKey]int{},
		reg:     reg,
		propose: propose,
	}
	p.normalize()
	p.client = &http.Client{Timeout: p.cfg.Timeout}
	return p
}

// normalize 零值字段取默认值。
func (p *prober) normalize() {
	if p.cfg.Interval <= 0 {
		p.cfg.Interval = defaultProbeInterval
	}
	if p.cfg.Timeout <= 0 {
		p.cfg.Timeout = defaultProbeTimeout
	}
	if p.cfg.UnhealthyAfter <= 0 {
		p.cfg.UnhealthyAfter = defaultProbeUnhealthyAfter
	}
}

// SetConfig 更新探测参数（Start 前调用，晚于 New 覆盖默认）；Timeout 变化时重建 http client。
func (p *prober) SetConfig(cfg ProbeConfig) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cfg = cfg
	p.normalize()
	if p.client == nil || p.client.Timeout != p.cfg.Timeout {
		p.client = &http.Client{Timeout: p.cfg.Timeout}
	}
}

// Start 启动探测循环；协程常驻，是否真正探测由 enabled 控制（集群模式仅 Leader 开启）。
// 重复调用无效果。
func (p *prober) Start(ctx context.Context) {
	p.startOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		c, cancel := context.WithCancel(ctx)
		p.mu.Lock()
		p.cancel = cancel
		interval := p.cfg.Interval
		p.mu.Unlock()
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-c.Done():
					return
				case <-ticker.C:
					if !p.enabled.Load() {
						continue
					}
					p.checkAll()
				}
			}
		}()
	})
}

// Close 停止探测循环并等待退出；幂等。
func (p *prober) Close() {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		cancel := p.cancel
		p.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		p.wg.Wait()
	})
}

// SetEnabled 启停探测（集群模式：仅 Leader 开启，随领导权切换调用）。
func (p *prober) SetEnabled(on bool) { p.enabled.Store(on) }

// checkAll 一轮全量探测（导出给测试）：只遍历持久实例，临时实例仍走 TTL 巡检。
// 实例健康态读的是巡检开始时的拷贝，残余竞态由 Apply 侧幂等矩阵吸收（重复翻转是 no-op）。
func (p *prober) checkAll() {
	p.mu.Lock()
	cfg := p.cfg
	client := p.client
	p.mu.Unlock()

	ctx := context.Background()
	for _, inst := range p.reg.persistentInstances() {
		if p.probe(inst, client, cfg.Timeout) {
			p.recordSuccess(ctx, inst.key(), !inst.Healthy)
			continue
		}
		p.recordFailure(ctx, inst.key(), inst.Healthy, cfg.UnhealthyAfter)
	}
}

// recordSuccess 探测健康：fails 清零；实例当前不健康则复活（MarkHealthy{reason:"probe"}）。
func (p *prober) recordSuccess(ctx context.Context, key InstanceKey, wasUnhealthy bool) {
	p.mu.Lock()
	delete(p.fails, key)
	p.mu.Unlock()
	if wasUnhealthy {
		p.proposeCmd(ctx, consensus.CmdMarkHealthy, HealthPayload{Key: key, Healthy: true, Reason: "probe"})
	}
}

// recordFailure 探测失败：fails++；连续失败达到阈值且当前健康则判不健康（MarkUnhealthy{reason:"probe"}）。
func (p *prober) recordFailure(ctx context.Context, key InstanceKey, wasHealthy bool, unhealthyAfter int) {
	p.mu.Lock()
	p.fails[key]++
	fails := p.fails[key]
	p.mu.Unlock()
	if fails >= unhealthyAfter && wasHealthy {
		p.proposeCmd(ctx, consensus.CmdMarkUnhealthy, HealthPayload{Key: key, Healthy: false, Reason: "probe"})
	}
}

// probe 单实例探测：probe="http" 走 GET（超时内 err==nil 且 StatusCode<400 为健康），
// 缺省走 TCP Dial。
func (p *prober) probe(inst *Instance, client *http.Client, timeout time.Duration) bool {
	addr := net.JoinHostPort(inst.IP, strconv.Itoa(inst.Port))
	if inst.Probe == "http" {
		resp, err := client.Get("http://" + addr + "/")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body) // 排干 body 以复用连接
		return resp.StatusCode < 400
	}
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// proposeCmd 构造并提交翻转命令。Propose 失败只记日志不中断本轮循环：
// 探测按周期重试，下一轮会重新收敛（与 lease 巡检「绝不直接改内存」同款边界）。
func (p *prober) proposeCmd(ctx context.Context, t consensus.CommandType, v any) {
	cmd, err := consensus.NewCommand(t, v)
	if err != nil {
		slog.Error("naming: probe build command failed", "type", t, "err", err)
		return
	}
	if err := p.propose(ctx, cmd); err != nil {
		slog.Warn("naming: probe propose failed", "type", t, "err", err)
	}
}
