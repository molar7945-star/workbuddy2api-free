package server

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"workbuddy2api/internal/auth"
	"workbuddy2api/internal/pool"
)

// withIllegalContentWindow 注入短判定窗（生产恒 60s；测试用短窗加速过期验证）。
func withIllegalContentWindow(t *testing.T, d time.Duration) {
	t.Helper()
	prev := illegalContentWindow
	illegalContentWindow = d
	t.Cleanup(func() { illegalContentWindow = prev })
}

// TestIllegalContentGateSingleAccountCounts 状态机单测：**单号反复命中永不判内容驱动**
// （真实封号是单账号属性）——每次都返回 count=true，让调用方照常累计。
func TestIllegalContentGateSingleAccountCounts(t *testing.T) {
	withIllegalContentWindow(t, time.Minute)
	var g illegalContentGate
	for n := 0; n < 10; n++ {
		count, clear := g.noteIllegal("u1")
		if !count {
			t.Fatalf("single account repeated hits must keep counting, iter=%d", n)
		}
		if len(clear) != 0 {
			t.Fatalf("single account must not produce clear list, iter=%d got %v", n, clear)
		}
	}
	if g.active() {
		t.Fatal("single account must not activate content-driven judgement")
	}
}

// TestIllegalContentGateMultiAccountTriggers 第二个不同号进入窗内 → 判为内容驱动：
// 本次返回 count=false（不记账），并返回窗内全部命中账号作为待撤销列表。
func TestIllegalContentGateMultiAccountTriggers(t *testing.T) {
	withIllegalContentWindow(t, time.Minute)
	var g illegalContentGate

	count, clear := g.noteIllegal("u1")
	if !count || len(clear) != 0 {
		t.Fatalf("first hit: count=%v clear=%v want true/nil", count, clear)
	}
	// 第二个不同号 → 达阈值：判内容驱动，撤销 u1 与 u2 的误记。
	count, clear = g.noteIllegal("u2")
	if count {
		t.Fatal("threshold crossing must not count (content-driven, not account ban)")
	}
	if len(clear) != 2 {
		t.Fatalf("clear list must contain both hit accounts, got %v", clear)
	}
	seen := map[string]bool{}
	for _, u := range clear {
		seen[u] = true
	}
	if !seen["u1"] || !seen["u2"] {
		t.Fatalf("clear list must be {u1,u2}, got %v", clear)
	}
	if !g.active() {
		t.Fatal("two distinct accounts must activate")
	}
	// 激活期内命中一律不记账。
	if c, _ := g.noteIllegal("u3"); c {
		t.Fatal("hits during active window must not count")
	}
}

// TestIllegalContentGateWindowExpiry 窗口过期自然解除：过期后单号命中重新开始计数
// （旧账已清，不残留触发）。
func TestIllegalContentGateWindowExpiry(t *testing.T) {
	withIllegalContentWindow(t, 80*time.Millisecond)
	var g illegalContentGate
	g.noteIllegal("u1")
	g.noteIllegal("u2") // 触发
	if !g.active() {
		t.Fatal("must activate")
	}
	time.Sleep(100 * time.Millisecond)
	if g.active() {
		t.Fatal("must expire")
	}
	// 解除后：单号命中应恢复计数（count=true），不因旧账残留而误判。
	if c, _ := g.noteIllegal("u3"); !c {
		t.Fatal("after expiry single hit must count again")
	}
}

// TestIllegalContentGateStaleHitsPruned 窗外旧命中不参与判定：u1 命中后等过窗，
// 再命中 u2 不应触发（u1 已被剪枝）。
func TestIllegalContentGateStaleHitsPruned(t *testing.T) {
	withIllegalContentWindow(t, 60*time.Millisecond)
	var g illegalContentGate
	g.noteIllegal("u1")
	time.Sleep(90 * time.Millisecond)
	count, clear := g.noteIllegal("u2")
	if !count {
		t.Fatal("u1's hit is stale and pruned -> u2 alone must still count")
	}
	if len(clear) != 0 {
		t.Fatalf("no activation expected, got clear=%v", clear)
	}
}

// ---------------------------------------------------------------------------
// 端到端：内容驱动 11140 不得污染整池账号
// ---------------------------------------------------------------------------

// TestChatIllegalContentDoesNotDisableWholePool 本机制的核心防护回归。
// 场景：一条坏 prompt 让轮转里的**每个**账号都撞 11140（内容属性，不是账号属性）。
// 旧行为（每号一次即禁用）：一轮请求就把整池号全废。新行为：第 2 个不同号命中时
// 判为内容驱动 → 不记账 + 撤销第 1 个号的误记 → 两个健康号都留在池中。
func TestChatIllegalContentDoesNotDisableWholePool(t *testing.T) {
	// 所有账号都对 11140 响应（模拟内容驱动的请求属性）。
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 403, `{"error":{"data":{"code":11140,"msg":"request illegal"}}}`, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at-1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at-2", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u3", AccessToken: "at-3", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up})

	// 一轮请求：轮转到多个号都会撞 11140。
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))

	// 关键断言：任何账号都**不得**因这一轮内容驱动命中而被禁用，
	// 且整池的 11140 计数都应为 0（第 2 号命中时已撤销第 1 号，激活期内不再记账）。
	for _, uid := range []string{"u1", "u2", "u3"} {
		st, ok := p.Status(uid)
		if !ok {
			t.Fatalf("%s missing", uid)
		}
		if st.Disabled {
			t.Errorf("%s must NOT be disabled by a content-driven 11140 burst: %+v", uid, st)
		}
		if st.IllegalFails != 0 {
			t.Errorf("%s illegal_fails=%d want 0 (content-driven hits must be cleared)", uid, st.IllegalFails)
		}
	}
}

// TestChatIllegalSingleAccountStillDisablesAtThreshold 反向回归：只有**一个**账号
// 每次都 11140（真实封号形态）→ 内容驱动判定不激活 → 计数正常累计 → 达阈禁用。
func TestChatIllegalSingleAccountStillDisablesAtThreshold(t *testing.T) {
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		if authz == "Bearer at-bad" {
			return 403, `{"error":{"data":{"code":11140,"msg":"request illegal"}}}`, false
		}
		return 200, sseOK, true
	})
	p := testPoolWith(
		&auth.Auth{UID: "bad", AccessToken: "at-bad", ExpiresAt: 9999999999},
		&auth.Auth{UID: "good", AccessToken: "at-good", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up})

	// 连打 threshold 轮。每轮 bad 命中一次（good 成功，不参与）。
	for i := 0; i < pool.IllegalThreshold(); i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
			strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
		if rec.Code != 200 {
			t.Fatalf("round %d code=%d body=%s", i, rec.Code, rec.Body)
		}
	}
	st, _ := p.Status("bad")
	if !st.Disabled {
		t.Fatalf("单账号持续 11140 应达阈禁用（内容驱动判定不得误放真封号）: %+v", st)
	}
	if !strings.Contains(st.DisabledReason, "11140") {
		t.Errorf("reason 应含 11140: %q", st.DisabledReason)
	}
	// good 不受影响。
	if gst, _ := p.Status("good"); gst.Disabled {
		t.Errorf("健康号不得被牵连: %+v", gst)
	}
}
