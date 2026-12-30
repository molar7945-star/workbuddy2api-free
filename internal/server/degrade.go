package server

import (
	"sync"
	"time"
)

// degradeGate 降级状态机：passthrough 模式下请求被上游内容策略拦截时，
// 切换到 Degraded 中性提示词，直到 TTL 到期重置。
//
// 定位：误报处理（与 internal/upstream/sanitize.go 同哲学）——内容拦截多为
// system 来源的指纹误报，换最小中性提示词即可绕开；不是对抗框架。
//
// 状态机：进程内存、重启清零（可接受：重启极少触发，且 custom 模式根本
// 不进降级路径）。降级期内的请求直达 Degraded，不再先撞 400。
//
// TTL 语义（缺陷修复 2026-10-25）：
//   - 旧版 until=次日 00:00 CST：一次误判可让全实例所有租户的 system 静默
//     失效一整天，代价与收益完全不成比例。新版默认 TTL 30m（short TTL），
//     可由配置 prompt.degrade_ttl 调整（见 server.Config.DegradeTTL）；
//   - Prompt.DegradeDisabled=true（config prompt.degrade_disabled）时整个
//     机制关闭：Trigger 变空操作，请求被内容拦截后直接走既有错误分支回客户端。
//   - 降级期内再次 Trigger 不续期（保持最早触发点的到期时刻，避免连环误判
//     无限延长降级）。
type degradeGate struct {
	mu      sync.Mutex
	until   time.Time
	disable bool
}

// NewDegradeGate 构造降级门。disabled=true 时机制整体关闭；ttl<=0 回落默认。
// 独立构造函数而非零值可用，是为了让 TTL/开关可配置（旧版零值即默认到午夜）。
func NewDegradeGate(disabled bool, ttl time.Duration) *degradeGate {
	return &degradeGate{disable: disabled}
}

// Active 当前是否处于降级期（now < until 且未被禁用）。
func (g *degradeGate) Active() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !g.disable && time.Now().Before(g.until)
}

// Disabled 机制是否被配置关闭（供 /status 透出）。
func (g *degradeGate) Disabled() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.disable
}

// Until 返回当前降级期截止时刻；未激活返回零值（供 /status 透出）。
func (g *degradeGate) Until() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.disable || time.Now().After(g.until) {
		return time.Time{}
	}
	return g.until
}

// Trigger 触发降级：从当前时刻起 +TTL（由 Config.DegradeTTL 决定，见 handler
// 触发点）。已在降级期内则不续期（保持最早触发点的到期语义）。
// 被禁用时为空操作。
func (g *degradeGate) Trigger(ttl time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.disable {
		return
	}
	if ttl <= 0 {
		ttl = defaultDegradeTTL
	}
	if !time.Now().Before(g.until) {
		// 已过期/未触发 → 设新的 until；未过期则保持原 until（不续期）。
		g.until = time.Now().Add(ttl)
	}
}

// defaultDegradeTTL 降级默认时长：30 分钟。一次误判的最大影响窗口从「到次日
// 00:00」（最长 24h）压到 30m；期间后续请求仍能享受降级绕开误报的收益，
// 但不再把整天的 system 语义全吞掉。
const defaultDegradeTTL = 30 * time.Minute

// nextMidnightCST 旧版「到次日 00:00 CST」语义，保留为纯函数供历史测试引用；
// 当前触发路径已改用 TTL（见 Trigger）。
//
// 边界语义：
//   - 23:59 → 次日 00:00（几秒后）
//   - 00:00 → 次日 00:00（刚过 00:00，下个零点是次日）
//
// 用固定 +08:00 偏移计算，避免依赖系统时区配置（容器/宿主机时区不确定）。
func nextMidnightCST(now time.Time) time.Time {
	cst := time.FixedZone("CST", 8*60*60)
	// 把 now 转到 CST 视角取当天 00:00，再加一天；若该 00:00 <= now 则再加一天。
	y, m, d := now.In(cst).Date()
	midnight := time.Date(y, m, d, 0, 0, 0, 0, cst)
	for !midnight.After(now) {
		midnight = midnight.Add(24 * time.Hour)
	}
	return midnight
}
