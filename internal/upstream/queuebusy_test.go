package upstream

import (
	"testing"
	"time"
)

// TestClassifyQueueBusy 排队拥堵（6020/6021/6022）必须归 ErrQueueBusy，**不能**归
// ErrSoftRate——后者会让 applyErrorPolicy 走账号级软冷却，一次全局拥堵把整池账号
// 逐个罚下（2026-10-26 事故：31 账号 25 个冷却，24 个触发码是 6021）。
func TestClassifyQueueBusy(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"6020 queue.waiting（带 retry_after）",
			`{"code":6020,"msg":"queue.waiting.title","requestId":"x","data":{"queue_position":6000,"queue_size":"999+","retry_after":40,"estimated_wait":30000}}`},
		{"6021 queue.full", `{"code":6021,"msg":"queue.full.title","requestId":"1df2c54178b98993dc1b6b2868486d73"}`},
		{"6022 queue.userLimit", `{"code":6022,"msg":"queue.userLimit.title","requestId":"d8bf6acd17c96b130d3a4e11b0b81d15"}`},
		{"code 字符串形态", `{"code":"6021","msg":"queue.full.title"}`},
		{"JSON 空格容差", `{ "code" : 6021 , "msg" : "queue.full.title" }`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(429, tc.body); got != ErrQueueBusy {
				t.Errorf("Classify(429, %q) = %v, want ErrQueueBusy", tc.body, got)
			}
		})
	}
}

// TestClassifyQueueBusyNotConfused 普通限流 / 模型级限流不得被误判为排队拥堵。
func TestClassifyQueueBusyNotConfused(t *testing.T) {
	cases := []struct{ name, body string }{
		{"裸 429", ``},
		{"6004 模型限流", `{"code":6004,"msg":"将在 2026-10-27 00:00:00 重置"}`},
		{"14003 模型繁忙", `{"code":14003,"msg":"too many requests"}`},
		{"14018 模型额度", `{"error":{"data":{"code":14018,"msg":"额度已用尽"}}}`},
		{"11140 限流文案", `{"code":11140,"msg":"The model provider is rate-limiting requests."}`},
		{"code 撞在 requestId 里", `{"code":5000,"msg":"x","requestId":"6021abc"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Classify(429, tc.body); got == ErrQueueBusy {
				t.Errorf("Classify(429, %q) 不应是 ErrQueueBusy", tc.body)
			}
		})
	}
}

// TestParseQueueRetryAfter 上游明示的 data.retry_after 解析（6020 常态）。
func TestParseQueueRetryAfter(t *testing.T) {
	cases := []struct {
		body string
		want time.Duration
		ok   bool
	}{
		{`{"code":6020,"data":{"retry_after":40}}`, 40 * time.Second, true},
		{`{"code":6020,"data":{"retry_after":"40"}}`, 40 * time.Second, true},
		{`{"code":6020, "data" : { "retry_after" : 7 }}`, 7 * time.Second, true},
		{`{"code":6021,"msg":"queue.full.title"}`, 0, false},      // 无该字段
		{`{"code":6020,"data":{"retry_after":0}}`, 0, false},      // 非正
		{`{"code":6020,"data":{"retry_after":-3}}`, 0, false},     // 负数
		{`{"code":6020,"data":{"retry_after":999999}}`, 0, false}, // 超上限丢弃
		{`{"code":6020,"data":{"retry_after":"abc"}}`, 0, false},  // 非数字
	}
	for _, tc := range cases {
		got, ok := ParseQueueRetryAfter(tc.body)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Errorf("ParseQueueRetryAfter(%q) = (%v,%v), want (%v,%v)", tc.body, got, ok, tc.want, tc.ok)
		}
	}
}

// TestQueueBusyCode 提取命中 code（仅观测用）。
func TestQueueBusyCode(t *testing.T) {
	cases := map[string]string{
		`{"code":6020,"msg":"queue.waiting.title"}`:   "6020",
		`{"code":6021,"msg":"queue.full.title"}`:      "6021",
		`{"code":6022,"msg":"queue.userLimit.title"}`: "6022",
		`{"code":6004,"msg":"x"}`:                     "",
		`{"code":5000,"msg":"x","requestId":"6021"}`:  "",
	}
	for body, want := range cases {
		if got := QueueBusyCode(body); got != want {
			t.Errorf("QueueBusyCode(%q) = %q, want %q", body, got, want)
		}
	}
}
