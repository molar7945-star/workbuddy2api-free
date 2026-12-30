package pool

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"workbuddy2api/internal/auth"
)

// illegalFailsOf 曝露 entry.illegalFails 供测试断言（包内私有 helper）。
func (p *Pool) illegalFailsOf(uid string) (int, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	e, ok := p.byUID[uid]
	if !ok {
		return 0, false
	}
	return e.illegalFails, true
}

// ---------------------------------------------------------------------------
// illegalFails（连续 11140）——与 sessionDeadFails 同构，但清零点不同
// ---------------------------------------------------------------------------

// TestNoteIllegalThresholdNotReached 前 N-1 次 11140 不 Disable：
// 11140 是双语义编码（内容安全审核 / 账号封禁），一次即禁用会把健康号误杀。
func TestNoteIllegalThresholdNotReached(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	for i := 1; i < illegalThreshold; i++ {
		if p.NoteIllegal("u1") {
			t.Fatalf("第 %d 次 11140 不应禁用（阈值 %d）", i, illegalThreshold)
		}
		st, _ := p.Status("u1")
		if st.Disabled {
			t.Fatalf("第 %d 次后不应 disabled: %+v", i, st)
		}
		if st.IllegalFails != i {
			t.Errorf("第 %d 次后 illegal_fails=%d want %d", i, st.IllegalFails, i)
		}
	}
	// 未达阈值时账号仍可选——这是「内容审核不罚号」的可观测形式。
	if got := p.Pick(""); got == nil || got.UID != "u1" {
		t.Fatalf("未达阈值账号应保持可选, got %+v", got)
	}
}

// TestNoteIllegalDisablesAtThreshold 达阈 → 禁用并清计数，reason 为不误导文案。
func TestNoteIllegalDisablesAtThreshold(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	for i := 1; i < illegalThreshold; i++ {
		p.NoteIllegal("u1")
	}
	if !p.NoteIllegal("u1") {
		t.Fatalf("第 %d 次 11140 应禁用", illegalThreshold)
	}
	st, _ := p.Status("u1")
	if !st.Disabled {
		t.Fatalf("达阈后应 disabled: %+v", st)
	}
	if st.IllegalFails != 0 {
		t.Errorf("达阈禁用后计数应清零: %d", st.IllegalFails)
	}
	if st.DisabledReason != illegalReason {
		t.Errorf("disabled_reason=%q want %q", st.DisabledReason, illegalReason)
	}
	// 文案不得声称需重新登录：实测被禁号 refresh 恒成功、chat 恒 403，重登解决不了。
	if strings.Contains(strings.ToLower(st.DisabledReason), "re-login") {
		t.Errorf("disabled_reason 不应要求重新登录（实测无效）: %q", st.DisabledReason)
	}
	if p.Pick("") != nil {
		t.Fatal("禁用账号不可被选中")
	}
}

// TestNoteSuccessClearsIllegalCount chat 成功清 11140 计数——本机制的容错核心：
// 健康号偶尔撞内容审核 → 下次正常请求成功 → 计数归零，永不凑满阈值。
func TestNoteSuccessClearsIllegalCount(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteIllegal("u1")
	p.NoteIllegal("u1")
	if n, _ := p.illegalFailsOf("u1"); n != 2 {
		t.Fatalf("precondition: illegalFails=%d want 2", n)
	}
	p.NoteSuccess("u1")
	if n, _ := p.illegalFailsOf("u1"); n != 0 {
		t.Errorf("成功应清 illegalFails, got %d", n)
	}
	st, _ := p.Status("u1")
	if st.IllegalFails != 0 {
		t.Errorf("Status.IllegalFails=%d want 0", st.IllegalFails)
	}
}

// TestClearSessionDeadDoesNotClearIllegal 关键区分：refresh 成功（ClearSessionDead）
// **不**清 11140 计数。理由：实测被禁号 refreshToken 恒换发成功（code=0，sid/scope 不变），
// 但 chat 恒 403——refresh 成功证明不了 chat 可用，若由它清零，真封号将永远凑不满阈值，
// 本机制被彻底废掉。清零点只有「chat 成功」（NoteSuccess）与「人工复活」。
func TestClearSessionDeadDoesNotClearIllegal(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteIllegal("u1")
	p.NoteIllegal("u1")
	p.ClearSessionDead("u1") // 模拟 keepalive refresh 成功
	if n, _ := p.illegalFailsOf("u1"); n != 2 {
		t.Fatalf("ClearSessionDead 不得清 illegalFails（refresh 成功证明不了 chat 可用）, got %d", n)
	}
	// 仍差 1 次即达阈，证明计数未被 refresh 冲掉。
	p.NoteIllegal("u1")
	if st, _ := p.Status("u1"); !st.Disabled {
		t.Fatalf("refresh 未清计数 → 第 3 次应达阈禁用: %+v", st)
	}
}

// TestClearIllegalResetsCount 显式 ClearIllegal 清计数器（内容驱动判定撤销误记时使用）。
func TestClearIllegalResetsCount(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteIllegal("u1")
	p.NoteIllegal("u1")
	p.ClearIllegal("u1")
	if n, _ := p.illegalFailsOf("u1"); n != 0 {
		t.Fatalf("ClearIllegal 应清零, got %d", n)
	}
	// 清零后需重新计满阈值。
	for i := 1; i < illegalThreshold; i++ {
		if p.NoteIllegal("u1") {
			t.Fatalf("清零后第 %d 次不应禁用", i)
		}
	}
	if !p.NoteIllegal("u1") {
		t.Fatalf("清零后第 %d 次应禁用", illegalThreshold)
	}
}

// TestReviveDisabledClearsIllegal 复活清 11140 计数：否则人工启用后只差 1 次就再被禁，
// 启用的意义被抹掉。
func TestReviveDisabledClearsIllegal(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	for i := 0; i < illegalThreshold; i++ {
		p.NoteIllegal("u1")
	}
	if st, _ := p.Status("u1"); !st.Disabled {
		t.Fatal("precondition: 应已禁用")
	}
	p.ReviveDisabled("u1")
	if n, _ := p.illegalFailsOf("u1"); n != 0 {
		t.Errorf("复活应清 illegalFails, got %d", n)
	}
	st, _ := p.Status("u1")
	if st.Disabled || st.DisabledReason != "" {
		t.Fatalf("复活应清 disabled/reason: %+v", st)
	}
	// 复活后可再次被选中。
	if got := p.Pick(""); got == nil || got.UID != "u1" {
		t.Fatalf("复活后账号应回到池子, got %+v", got)
	}
}

// ---------------------------------------------------------------------------
// 持久化
// ---------------------------------------------------------------------------

// TestIllegalFailsPersistRoundTrip 11140 计数已持久化：落盘 → 重启 → 恢复，
// 且从恢复值继续累计（上游持续封禁时不用重新吃 2 次失败）。
func TestIllegalFailsPersistRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteIllegal("u1")
	p.NoteIllegal("u1") // illegalFails=2（未达阈值）
	p.Flush()

	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	n, ok := p2.illegalFailsOf("u1")
	if !ok {
		t.Fatal("重启后账号缺失")
	}
	if n != 2 {
		t.Fatalf("恢复后 illegalFails=%d want 2（计数未持久化）", n)
	}
	if !p2.NoteIllegal("u1") {
		t.Fatal("恢复计数=2 后第 3 次应禁用（从恢复值继续累计）")
	}
	if st, _ := p2.Status("u1"); !st.Disabled {
		t.Fatal("恢复后达阈应 disabled")
	}
}

// TestIllegalFailsPersistWritesZero 零值也显式落盘（运维口径，同 session_dead_fails）。
func TestIllegalFailsPersistWritesZero(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteSuccess("u1") // 制造 dirty 让 Flush 真正写盘
	p.Flush()

	raw, err := os.ReadFile(fp)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"illegal_fails": 0`) {
		t.Errorf("illegalFails=0 时也应显式写出（运维可见）:\n%s", raw)
	}
}

// TestIllegalFailsClearPersists 清零（chat 成功 / 人工复活）同样落盘，重启后不残留。
func TestIllegalFailsClearPersists(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "state.json")
	p := New(fp)
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteIllegal("u1")
	p.NoteIllegal("u1")
	p.ClearIllegal("u1")
	p.Flush()

	p2 := New(fp)
	p2.Add(&auth.Auth{UID: "u1"})
	if n, _ := p2.illegalFailsOf("u1"); n != 0 {
		t.Errorf("清零后重启 illegalFails=%d want 0", n)
	}
}

// TestStatusExposesIllegalFails /status 透出计数（管理端据此显示"再撞 N 次将被禁用"）。
func TestStatusExposesIllegalFails(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "u1"})
	p.NoteIllegal("u1")
	st, _ := p.Status("u1")
	if st.IllegalFails != 1 {
		t.Errorf("Status.IllegalFails=%d want 1（应透出供运维观测）", st.IllegalFails)
	}
	if st.Disabled {
		t.Errorf("单次命中不应禁用: %+v", st)
	}
}

// TestNoteIllegalUnknownUID 不存在的 uid 为空操作（不 panic）。
func TestNoteIllegalUnknownUID(t *testing.T) {
	p := New("")
	if p.NoteIllegal("nope") {
		t.Fatal("未知 uid 应返回 false")
	}
	p.ClearIllegal("nope") // 不得 panic
}
