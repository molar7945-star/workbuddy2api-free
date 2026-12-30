// illegalcontent.go 11140「request illegal」内容驱动判定状态机。
//
// 背景（本机制要解决的核心歧义）：11140 在上游是**双语义**编码——内容安全审核未通过
// 与账号级封禁共用同一 code+msg，响应上无法区分。上游 /v2 路径的 displayMsg 明写
// 「内容未通过安全审核，请调整后重试」（en: The content did not pass the safety review），
// 而实测被禁号的 billing/trial/models 全 200、仅 chat 恒 403，证明该码确实同时承载
// 「这条内容被拦」与「这个账号被封」两种含义。
//
// 为什么需要独立于账号计数的判据：若只按「每账号连续 N 次」计数，**内容驱动**的 11140
// 会同时污染整个池——一条触发审核的 prompt 在当前轮转里连撞 3 个账号，于是 3 个健康号
// 各自 +1；用户重发 3 次，全池账号一起达阈、一起被禁用。这比原来的「一次即禁」更糟
// （原行为只废一个号）。实测日志 2026-09-17 16:44:18 两号同秒 403 正是这个形态。
//
// 判定依据=命中的**账号分布**（与 wafIPGate 同一思路，见 wafip.go）：
//   - 真实封号是**单账号属性**：只有那个号会被拦，同池其他号照常 200；
//   - 内容驱动是**请求属性**：同一条 prompt 换哪个号都撞，短窗内多号接连命中。
//
// 故：短窗内 ≥illegalContentThreshold 个**不同** UID 命中 11140 → 判为内容驱动，
// 对窗内所有账号撤销误记的封禁进度（ClearIllegal），并在激活期内不再累计。
// 单号反复命中（真实封号）永不触发本判定——「只数不同号」的阈值语义与 wafIPGate 一致。
//
// 归属层评估：放 server（Handler 局部）而非 pool——「多个账号的命中分布」是跨 UID 的
// 进程级证据，不属于任何单个账号，pool 是账号级记账层（与 wafIPGate 的归属评估同理）。
// 进程内状态、重启清零（窗口 60s，重建成本极低）。
package server

import (
	"log"
	"sync"
	"time"
)

// illegalContentWindow 内容驱动判定的滑动窗 + 激活时长：窗内不同账号命中 11140
// 达阈值即判内容驱动，激活同样长（到期自然解除，不主动探测）。
// 取 60s，与 wafIPWindow 同值：二者的判定对象都是「一次用户请求在轮转中放大出的
// 多号命中」，时间尺度同一量级（轮转退避 500ms/1s 起，一条 prompt 的轮转在秒级内完成）。
var illegalContentWindow = 60 * time.Second

// illegalContentThreshold 判定阈值：窗内不同 UID 数达到该值判为内容驱动。
// 取 2——「多号」的最小定义。单号反复命中（真实封号）永不触发，避免把真封号
// 误判成内容问题而放过；两个不同号在 60s 内接连撞 11140，已是「换号也撞」的直接证据
// （内容在请求里，不在账号里）。阈值取最小值的收益：多号误记的窗口最短，
// 第 2 个号命中时即撤销第 1 个号的误记。
const illegalContentThreshold = 2

// illegalContentGate 11140 内容驱动判定状态机（Handler 内嵌，零值可用）。
type illegalContentGate struct {
	mu    sync.Mutex
	hits  map[string]time.Time // uid → 最近一次 11140 命中时刻（判定窗内，惰性剪枝）
	until time.Time            // 内容驱动激活截止；零值 = 未激活
}

// noteIllegal 记一次某账号的 11140 命中，返回本次**是否应计入该账号的封禁进度**
// （调用方据此决定要不要调 Pool.NoteIllegal），以及需要撤销误记的账号列表
// （调用方逐个调 Pool.ClearIllegal）。
//
//   - 已激活（now < until）：内容驱动期内的命中一律不计（return false）——这正是
//     本机制的目的：一条坏 prompt 的后续轮转不再往任何账号头上记账。
//   - 未激活：记 hits[uid]=now（同号重复命中覆盖不累计，判定口径是「不同号数」），
//     剪掉窗外的过期命中；不同 UID 数达 illegalContentThreshold → 判内容驱动：
//     激活到 now+illegalContentWindow，返回**窗内全部命中账号**作为待撤销列表
//     （含本次与先前被误记的号），清空判定窗（解除后需全新命中重新判定，不叠旧账）。
//   - 否则（仍是单号命中）→ return true：可能是真实封号，照常累计，由 NoteIllegal
//     的连续阈值决定何时禁用。
func (g *illegalContentGate) noteIllegal(uid string) (count bool, clearUIDs []string) {
	now := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if now.Before(g.until) {
		return false, nil // 内容驱动期内：不记账（已在激活时撤销过历史误记）
	}
	if g.hits == nil {
		g.hits = map[string]time.Time{}
	}
	g.hits[uid] = now
	for u, t := range g.hits {
		if now.Sub(t) > illegalContentWindow {
			delete(g.hits, u)
		}
	}
	if len(g.hits) >= illegalContentThreshold {
		clear := make([]string, 0, len(g.hits))
		for u := range g.hits {
			clear = append(clear, u)
		}
		g.until = now.Add(illegalContentWindow)
		log.Printf("WARN: [server] 11140 judged content-driven: %d accounts hit within %s (likely content review, not account ban) -> clearing their ban progress until %s",
			len(g.hits), illegalContentWindow, g.until.Format(time.RFC3339))
		g.hits = map[string]time.Time{}
		return false, clear
	}
	return true, nil
}

// active 报告内容驱动判定是否激活（用于日志措辞/观测；不影响判定本身）。
func (g *illegalContentGate) active() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return time.Now().Before(g.until)
}
