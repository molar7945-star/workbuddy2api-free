package server

import (
	"testing"
	"time"
)

// TestNextMidnightCSTBoundaries 边界：CST 视角下当日 00:00 之后 → 次日 00:00，
// 23:59 → 次日 00:00，正午 → 次日 00:00。用固定 +08:00 偏移计算，不依赖系统时区。
// （nextMidnightCST 已不再是触发路径——降级改为 TTL——保留为纯函数回归。）
func TestNextMidnightCSTBoundaries(t *testing.T) {
	cst := time.FixedZone("CST", 8*60*60)
	cases := []struct {
		name string
		now  time.Time
	}{
		{"23:59 -> next 00:00", time.Date(2026, 9, 11, 23, 59, 0, 0, cst)},
		{"00:00:01 -> next 00:00", time.Date(2026, 9, 11, 0, 0, 1, 0, cst)},
		{"12:00 -> next 00:00", time.Date(2026, 9, 11, 12, 0, 0, 0, cst)},
		{"00:00:00 exact -> next 00:00", time.Date(2026, 9, 11, 0, 0, 0, 0, cst)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := nextMidnightCST(tc.now)
			if !got.After(tc.now) {
				t.Fatalf("until %v not after now %v", got, tc.now)
			}
			// CST 视角下必须落在 00:00:00。
			if g := got.In(cst); g.Hour() != 0 || g.Minute() != 0 || g.Second() != 0 {
				t.Errorf("until CST = %02d:%02d:%02d, want 00:00:00", g.Hour(), g.Minute(), g.Second())
			}
		})
	}
}

// TestNextMidnightCSTCrossMonth 跨月：月末 23:59 → 次月 1 日 00:00。
func TestNextMidnightCSTCrossMonth(t *testing.T) {
	cst := time.FixedZone("CST", 8*60*60)
	now := time.Date(2026, 1, 31, 23, 59, 0, 0, cst)
	got := nextMidnightCST(now)
	want := time.Date(2026, 2, 1, 0, 0, 0, 0, cst)
	if !got.Equal(want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

// TestDegradeGateActiveTriggered Active() 在 Trigger 后为 true，TTL 到期后为 false。
func TestDegradeGateActiveTriggered(t *testing.T) {
	g := NewDegradeGate(false, 30*time.Minute)
	if g.Active() {
		t.Error("fresh gate should not be active")
	}
	g.Trigger(30 * time.Minute)
	if !g.Active() {
		t.Error("after Trigger should be active")
	}
}

// TestDegradeGateTriggerNoRenewal 降级期内再次 Trigger 不续期（保持最早触发点的到期时刻）。
// 缺陷修复 2026-10-25：TTL 语义（旧版 until=次日 00:00）。
func TestDegradeGateTriggerNoRenewal(t *testing.T) {
	g := NewDegradeGate(false, time.Hour)
	g.Trigger(time.Hour)
	first := g.Until()
	// 再次 Trigger：仍在降级期内，until 不应改变。
	g.Trigger(time.Hour)
	second := g.Until()
	if !first.Equal(second) {
		t.Errorf("Trigger during active should not renew: first=%v second=%v", first, second)
	}
}

// TestDegradeGateTTLExpiry TTL 到期后自动解除（旧版要到次日 00:00，影响窗口最长 24h）。
func TestDegradeGateTTLExpiry(t *testing.T) {
	g := NewDegradeGate(false, 50*time.Millisecond)
	g.Trigger(50 * time.Millisecond)
	if !g.Active() {
		t.Fatal("should be active right after trigger")
	}
	time.Sleep(80 * time.Millisecond)
	if g.Active() {
		t.Error("should be inactive after TTL expiry")
	}
	if !g.Until().IsZero() {
		t.Errorf("Until should be zero after expiry, got %v", g.Until())
	}
}

// TestDegradeGateDisabled 机制被禁用时：Trigger 空操作、Active 恒 false。
// 对应 config prompt.degrade_disabled（多租户网关逃生门）。
func TestDegradeGateDisabled(t *testing.T) {
	g := NewDegradeGate(true, 30*time.Minute)
	g.Trigger(30 * time.Minute)
	if g.Active() {
		t.Error("disabled gate should never be active")
	}
	if !g.Until().IsZero() {
		t.Errorf("disabled gate Until should be zero, got %v", g.Until())
	}
	if !g.Disabled() {
		t.Error("Disabled() should report true")
	}
}

// TestDegradeGateZeroTTLFallback ttl<=0 回落默认（handler 已兜底，gate 内部双保险）。
func TestDegradeGateZeroTTLFallback(t *testing.T) {
	g := NewDegradeGate(false, 0)
	g.Trigger(0) // ttl<=0 → defaultDegradeTTL
	if !g.Active() {
		t.Fatal("should be active after trigger with zero ttl")
	}
	// until 应在 now + defaultDegradeTTL 附近（±5s 容差）。
	want := time.Now().Add(defaultDegradeTTL)
	if d := g.Until().Sub(want); d > 5*time.Second || d < -5*time.Second {
		t.Errorf("until = %v, want ~%v", g.Until(), want)
	}
}

// TestDegradeStatusShape /status 的 degrade 快照字段完整性。
func TestDegradeStatusShape(t *testing.T) {
	h := NewHandler(Config{PromptMode: "passthrough", DegradeTTL: 30 * time.Minute})
	st := h.degradeStatus()
	if v, ok := st["active"].(bool); !ok || v {
		t.Errorf("fresh handler degrade.active should be false, got %v", st["active"])
	}
	if v, ok := st["disabled"].(bool); !ok || v {
		t.Errorf("degrade.disabled should be false, got %v", st["disabled"])
	}
	if v, ok := st["ttl"].(string); !ok || v != "30m0s" {
		t.Errorf("degrade.ttl should be 30m0s, got %v", st["ttl"])
	}
	if _, ok := st["until"]; ok {
		t.Error("fresh handler should not expose until")
	}
	// 触发后 until 出现。
	h.degrade.Trigger(h.cfg.DegradeTTL)
	st = h.degradeStatus()
	if v, ok := st["active"].(bool); !ok || !v {
		t.Errorf("after trigger degrade.active should be true, got %v", st["active"])
	}
	if _, ok := st["until"].(string); !ok {
		t.Errorf("after trigger degrade.until should be RFC3339 string, got %v", st["until"])
	}
}
