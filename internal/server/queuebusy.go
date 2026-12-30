// queuebusy.go 上游「排队拥堵」进程级短闸（对应 upstream.ErrQueueBusy）。
//
// 背景（线上事故 2026-10-26）：上游在高峰期会返回 429 + 业务 code 6020/6021/6022
// （queue.waiting / queue.full / queue.userLimit）。这是**全局服务容量饱和**，
// 与账号、与模型都无关——实测 3 小时内 81 次、横跨 24 个账号，queue_position 6000、
// queue_size "999+" 是共享队列长度。
//
// 旧行为把它归 ErrSoftRate，applyErrorPolicy 走**账号级**软冷却：一次全局拥堵把
// 整池账号逐个罚下（22:00 快照 31 账号里 25 个冷却，其中 24 个触发码是 6021，
// healthy 只剩 4）。这就是用户看到的「一大堆池子都在冷却中」。
//
// 新行为：不罚任何账号，改用进程级短闸——
//   - 命中后开闸 queueBusyDuration（优先取上游 body 的 data.retry_after，6020 常态
//     带 40 秒；无限额则在 [queueBusyMin, queueBusyMax] 内退避）；
//   - 闸开期间**新请求**直接快速失败 429（带 retry_after 提示），不再去撞上游，
//     也不再消耗任何账号的冷却预算；
//   - 闸到期自然解除，下一次真实请求就是探测（不做主动探测，同 wafIPGate 哲学）。
//
// 归属层：放 server（Handler 局部）而非 pool——队列长度是上游的**全局**状态，
// 不属于任何单个账号，pool 是账号级记账层。与 degradeGate / wafIPGate 同风格
// （mu + until，进程内存、重启清零）。
package server

import (
	"log"
	"sync"
	"time"
)

// 闸时长边界。var 而非 const：测试需要注入毫秒级值验证到期/钳制逻辑
// （与 wafIPWindow 同一手法）；生产恒为下列默认值。
var (
	// queueBusyMin 最小闸时长。取 10s：够让上游队列往前挪一截，又不至于让
	// 客户端觉得「卡住了」。
	queueBusyMin = 10 * time.Second
	// queueBusyMax 闸时长封顶。取 60s：队列拥堵通常秒~分钟级缓解；再长就该让
	// 客户端自己重试（返回 429 + retry_after，客户端有完整决策信息）。
	queueBusyMax = 60 * time.Second
	// queueBusyDefault 无 retry_after 时实际使用的闸时长（落在 min/max 之间）。
	queueBusyDefault = 20 * time.Second
)

// queueBusyGate 排队拥堵短闸（Handler 内嵌，零值可用）。
type queueBusyGate struct {
	mu    sync.Mutex
	until time.Time // 闸截止；零值/已过 = 未闸
	// reason 最近一次触发时的上游 code（6020/6021/6022），供 /status 与日志排查。
	code string
	// hits 累计触发次数（进程生命周期内），供 /status 观察上游拥堵频率。
	hits int64
}

// trigger 按上游明示的等待时长开闸（d<=0 用默认值），返回开闸后的截止时刻。
//
// 语义选择：
//   - 闸已开且新截止更早 → 不缩短（保持已承诺给客户端的等待时长）；
//   - 闸已开且新截止更晚 → 延长（上游表示还要更久，如实反映）。
//
// 与 degradeGate 的「不续期」相反，是刻意的：降级是**网关侧策略**，不该被连环
// 误判无限延长；队列拥堵是**上游事实**，延长即如实反映上游状况。
func (g *queueBusyGate) trigger(d time.Duration, code string) time.Time {
	if d <= 0 {
		d = queueBusyDefault
	}
	if d < queueBusyMin {
		d = queueBusyMin
	}
	if d > queueBusyMax {
		d = queueBusyMax
	}
	now := time.Now()
	until := now.Add(d)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.hits++
	g.code = code
	if until.After(g.until) {
		prev := g.until
		g.until = until
		if !now.Before(prev) { // 从「未闸」进入「闸中」才打日志，避免延长刷屏
			log.Printf("WARN: [server] upstream queue busy (code %s): %s gate until %s",
				code, d, until.Format(time.RFC3339))
		}
	}
	return g.until
}

// active 报告闸是否打开，打开时返回剩余时长。
func (g *queueBusyGate) active() (bool, time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	left := time.Until(g.until)
	if left <= 0 {
		return false, 0
	}
	return true, left
}

// snapshot /status 用的短闸状态。
func (g *queueBusyGate) snapshot() map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	st := map[string]any{
		"hits": g.hits,
	}
	if left := time.Until(g.until); left > 0 {
		st["active"] = true
		st["until"] = g.until.Format(time.RFC3339)
		st["remaining_sec"] = int(left.Seconds())
		if g.code != "" {
			st["code"] = g.code
		}
	} else {
		st["active"] = false
	}
	return st
}
