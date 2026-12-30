package upstream

import (
	"strings"
	"testing"
)

func TestErrorMessageExtraction(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "top-level msg wins over displayMsg",
			body: `{"code":6004,"msg":"您的使用量已超出频率限制，将在 2026-11-11 03:37:23 UTC+8 重置","requestId":"r1","displayMsg":{"zh":"限流"}}`,
			want: "您的使用量已超出频率限制，将在 2026-11-11 03:37:23 UTC+8 重置",
		},
		{
			name: "nested error/data msg",
			body: `{"error":{"data":{"code":11140,"msg":"request illegal"}}}`,
			want: "request illegal",
		},
		{
			name: "nested error message",
			body: `{"error":{"code":"11102","message":"model service info not found"}}`,
			want: "model service info not found",
		},
		{
			name: "displayMsg zh fallback",
			body: `{"code":11102,"displayMsg":{"zh":"当前模型不可用，请切换模型","en":"Model unavailable"}}`,
			want: "当前模型不可用，请切换模型",
		},
		{
			name: "displayMsg en fallback",
			body: `{"code":11102,"displayMsg":{"en":"Model unavailable"}}`,
			want: "Model unavailable",
		},
		{
			name: "plain text fallback",
			body: `Forbidden: request blocked by WAF`,
			want: "Forbidden: request blocked by WAF",
		},
		{name: "empty body", body: ``, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ErrorMessage(tc.body); got != tc.want {
				t.Errorf("ErrorMessage()=%q want %q", got, tc.want)
			}
		})
	}
}

func TestErrorMessageTruncatesLongBody(t *testing.T) {
	body := strings.Repeat("x", maxErrorMessageRunes+100)
	got := ErrorMessage(body)
	r := []rune(got)
	if len(r) != maxErrorMessageRunes+1 { // 截断后加一个省略号
		t.Fatalf("len=%d want %d", len(r), maxErrorMessageRunes+1)
	}
	if !strings.HasSuffix(got, "…") {
		t.Errorf("truncated message should end with ellipsis: %q", got[len(got)-8:])
	}
}

func TestErrorCodeAndRequestID(t *testing.T) {
	top := `{"code":6004,"msg":"rate limited","requestId":"req-top"}`
	if got := ErrorCode(top); got != "6004" {
		t.Errorf("ErrorCode()=%q want 6004", got)
	}
	if got := ErrorRequestID(top); got != "req-top" {
		t.Errorf("ErrorRequestID()=%q want req-top", got)
	}

	nested := `{"error":{"data":{"code":11140,"msg":"request illegal","requestId":"req-nested"}}}`
	if got := ErrorCode(nested); got != "11140" {
		t.Errorf("nested ErrorCode()=%q want 11140", got)
	}
	if got := ErrorRequestID(nested); got != "req-nested" {
		t.Errorf("nested ErrorRequestID()=%q want req-nested", got)
	}

	stringCode := `{"error":{"code":"11102","message":"model service info not found"}}`
	if got := ErrorCode(stringCode); got != "11102" {
		t.Errorf("string ErrorCode()=%q want 11102", got)
	}
	if got := ErrorCode(`{"code":0,"msg":"ok"}`); got != "" {
		t.Errorf("zero code should be empty, got %q", got)
	}
}

func TestIsAccountRestricted(t *testing.T) {
	positives := []string{
		`{"code":11140,"msg":"request illegal","displayMsg":{"en":"Your account has been restricted due to unusual activity","zh":"您的账号因异常活动被限制"}}`,
		`{"code":11140,"msg":"账号已被限制"}`,
		`{"code":11140,"msg":"account restricted"}`,
		`{"code":11140,"msg":"restricted due to unusual activity"}`,
	}
	for _, body := range positives {
		if !IsAccountRestricted(body) {
			t.Errorf("IsAccountRestricted()=false want true for %s", body)
		}
	}

	negatives := []string{
		// 11140 的内容审核语义：不得当成封号。
		`{"code":11140,"msg":"request illegal","displayMsg":{"zh":"内容未通过安全审核，请调整后重试"}}`,
		`{"code":11140,"msg":"request illegal"}`,
		// 11140 的模型级限流语义。
		`{"code":11140,"msg":"The model provider is rate-limiting requests. Please wait a moment and try again."}`,
		`{"code":6004,"msg":"您的使用量已超出频率限制"}`,
	}
	for _, body := range negatives {
		if IsAccountRestricted(body) {
			t.Errorf("IsAccountRestricted()=true want false for %s", body)
		}
	}
}

func TestAccountRestrictedMessagePrefersDisplayZH(t *testing.T) {
	body := `{"code":11140,"msg":"request illegal","displayMsg":{"en":"Your account has been restricted due to unusual activity","zh":"您的账号因异常活动被限制"}}`
	if got := AccountRestrictedMessage(body); got != "您的账号因异常活动被限制" {
		t.Errorf("AccountRestrictedMessage()=%q want zh displayMsg", got)
	}
	if got := AccountRestrictedMessage(`{"code":11140,"msg":"request illegal"}`); got != "request illegal" {
		t.Errorf("fallback to msg: %q", got)
	}
	if got := AccountRestrictedMessage(""); !strings.Contains(got, "restricted") {
		t.Errorf("empty body should yield explicit fallback, got %q", got)
	}
}
