package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"workbuddy2api/internal/auth"
	"workbuddy2api/internal/upstream"
)

// TestQueueBusyGateTriggerAndExpire 短闸基本语义：触发后 active 且带剩余时长，
// 到期自动解除。对应 upstream.ErrQueueBusy 的进程级退避。
func TestQueueBusyGateTriggerAndExpire(t *testing.T) {
	// 注入毫秒级边界（生产值是 10s/60s/20s），否则闸最短也是 10s、测不到到期。
	savedMin, savedDef := queueBusyMin, queueBusyDefault
	queueBusyMin, queueBusyDefault = 20*time.Millisecond, 20*time.Millisecond
	defer func() { queueBusyMin, queueBusyDefault = savedMin, savedDef }()

	var g queueBusyGate
	if on, _ := g.active(); on {
		t.Fatal("fresh gate should not be active")
	}
	until := g.trigger(50*time.Millisecond, "6021")
	if on, left := g.active(); !on || left <= 0 {
		t.Fatalf("after trigger should be active with remaining>0, got on=%v left=%v", on, left)
	}
	if !until.After(time.Now()) {
		t.Errorf("until %v should be in the future", until)
	}
	time.Sleep(80 * time.Millisecond)
	if on, _ := g.active(); on {
		t.Error("should be inactive after expiry")
	}
}

// TestQueueBusyGateClamps 闸时长钳制：低于 min 抬到 min，高于 max 压到 max，
// 零值用默认。防止上游给 999999 秒之类异常值把服务锁死。
func TestQueueBusyGateClamps(t *testing.T) {
	cases := []struct{ in, want time.Duration }{
		{0, queueBusyDefault},
		{time.Second, queueBusyMin},
		{10 * time.Minute, queueBusyMax},
	}
	for _, tc := range cases {
		var g queueBusyGate
		until := g.trigger(tc.in, "6020")
		if got := time.Until(until); got < tc.want-2*time.Second || got > tc.want+2*time.Second {
			t.Errorf("trigger(%v) remaining = %v, want ~%v", tc.in, got, tc.want)
		}
	}
}

// TestQueueBusyGateExtend 上游表示更久 → 延长；表示更短 → 不缩短（已承诺给
// 客户端的等待时长不该被打折）。
func TestQueueBusyGateExtend(t *testing.T) {
	var g queueBusyGate
	g.trigger(30*time.Second, "6021")
	long := g.trigger(60*time.Second, "6021") // 更晚 → 延长
	if time.Until(long) < 50*time.Second {
		t.Errorf("longer request should extend, remaining=%v", time.Until(long))
	}
	var g2 queueBusyGate
	g2.trigger(60*time.Second, "6021")
	short := g2.trigger(10*time.Second, "6021") // 更早 → 不缩短
	if time.Until(short) < 50*time.Second {
		t.Errorf("shorter request must not shorten, remaining=%v", time.Until(short))
	}
}

// TestQueueBusyNoAccountPenalty 核心回归：一次排队拥堵**不得**让任何账号进入冷却。
//
// 这是 2026-10-26 事故的直接防线——旧逻辑把 6021 归 ErrSoftRate 走账号级软冷却，
// 一次全局拥堵把 25/31 个账号逐个罚下。
func TestQueueBusyNoAccountPenalty(t *testing.T) {
	var calls int
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{
				StatusCode: 429,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io_NopCloser(`{"code":6021,"msg":"queue.full.title","requestId":"abc"}`),
			}, nil
		})},
		ChatBaseCN: "https://fake.example",
	}
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up, PromptMode: "passthrough"})

	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	// 返回 429 + queue_busy（而不是 503 全池不可用）。
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("code=%d body=%s, want 429", rec.Code, rec.Body)
	}
	var resp struct {
		Error struct {
			Code       string `json:"code"`
			RetryAfter int    `json:"retry_after"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v body=%s", err, rec.Body)
	}
	if resp.Error.Code != "queue_busy" {
		t.Errorf("error.code = %q, want queue_busy", resp.Error.Code)
	}
	// Retry-After 头必须存在（客户端据此安排重试）。
	if ra := rec.Header().Get("Retry-After"); ra == "" {
		t.Error("Retry-After header missing")
	}

	// 关键断言：两个账号都**没有**被冷却，仍在池中可选。
	total, healthy, cooling, _, _ := p.CountsDetailed()
	if cooling != 0 {
		t.Errorf("cooling = %d, want 0（排队拥堵不得产生账号级冷却）", cooling)
	}
	if healthy != total {
		t.Errorf("healthy = %d / total = %d, want all healthy", healthy, total)
	}
	// 只撞了一次上游就终止轮转（不放大 MaxRotate 倍继续烧账号）。
	if calls != 1 {
		t.Errorf("upstream calls = %d, want 1（开闸即终止轮转）", calls)
	}
}

// TestQueueBusyGateBlocksSubsequentRequests 闸开期间的新请求直接快速失败，
// 不再撞上游（不消耗任何账号预算）。
func TestQueueBusyGateBlocksSubsequentRequests(t *testing.T) {
	var calls int
	up := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			return &http.Response{
				StatusCode: 429,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io_NopCloser(`{"code":6020,"msg":"queue.waiting.title","data":{"retry_after":40}}`),
			}, nil
		})},
		ChatBaseCN: "https://fake.example",
	}
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, PromptMode: "passthrough"})

	body := `{"model":"glm-5.2","messages":[{"role":"user","content":"hi"}]}`
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
	if calls != 1 {
		t.Fatalf("first request calls = %d, want 1", calls)
	}
	// 第二次：闸已开 → 不碰上游。
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body)))
	if calls != 1 {
		t.Errorf("second request calls = %d, want still 1（闸开期间不撞上游）", calls)
	}
	if rec2.Code != http.StatusTooManyRequests {
		t.Errorf("second request code = %d, want 429", rec2.Code)
	}
}

// TestQueueBusyStatusExposed /status 顶层 queue_busy 字段（全局状态，不进 accounts）。
func TestQueueBusyStatusExposed(t *testing.T) {
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, PromptMode: "passthrough"})
	st := h.queueBusy.snapshot()
	if v, ok := st["active"].(bool); !ok || v {
		t.Errorf("fresh queue_busy.active should be false, got %v", st["active"])
	}
	h.queueBusy.trigger(30*time.Second, "6021")
	st = h.queueBusy.snapshot()
	if v, ok := st["active"].(bool); !ok || !v {
		t.Errorf("after trigger queue_busy.active should be true, got %v", st["active"])
	}
	if _, ok := st["until"].(string); !ok {
		t.Errorf("active gate should expose until, got %v", st["until"])
	}
	if c, ok := st["code"].(string); !ok || c != "6021" {
		t.Errorf("queue_busy.code = %v, want 6021", st["code"])
	}
	if n, ok := st["hits"].(int64); !ok || n != 1 {
		t.Errorf("queue_busy.hits = %v, want 1", st["hits"])
	}
}

// io_NopCloser 避免和 handler_test.go 里的同名 helper 冲突（本文件自给自足）。
func io_NopCloser(s string) interface {
	Read([]byte) (int, error)
	Close() error
} {
	return nopCloser{strings.NewReader(s)}
}

type nopCloser struct{ *strings.Reader }

func (nopCloser) Close() error { return nil }
