package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"workbuddy2api/internal/auth"
	"workbuddy2api/internal/upstream"
)

type oaiErrorEnvelope struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Param   any    `json:"param"`
		Code    string `json:"code"`
	} `json:"error"`
}

func decodeErrorEnvelope(t *testing.T, rec *httptest.ResponseRecorder) oaiErrorEnvelope {
	t.Helper()
	var e oaiErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
		t.Fatalf("resp not json: %v body=%s", err, rec.Body)
	}
	return e
}

// TestChatModelBlockedReturns404FailFast 11102「该后端无此模型」必须立即回
// 404 invalid_request_error / model_not_found，且**不轮转**（只打一次上游）。
func TestChatModelBlockedReturns404FailFast(t *testing.T) {
	calls := 0
	const body = `{"code":11102,"msg":"model [glm-5.2] service info not found","requestId":"req-model-404","displayMsg":{"zh":"当前模型不可用，请切换模型","en":"Model unavailable. Please switch models"}}`
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 404, body, false
	})
	p := testPoolWith(
		&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u2", AccessToken: "at2", ExpiresAt: 9999999999},
		&auth.Auth{UID: "u3", AccessToken: "at3", ExpiresAt: 9999999999},
	)
	h := NewHandler(Config{Pool: p, Upstream: up, MaxRotate: 3})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))

	if rec.Code != http.StatusNotFound {
		t.Fatalf("code=%d body=%s (want 404)", rec.Code, rec.Body)
	}
	e := decodeErrorEnvelope(t, rec)
	if e.Error.Type != "invalid_request_error" {
		t.Errorf("type=%q want invalid_request_error", e.Error.Type)
	}
	if e.Error.Code != "model_not_found" {
		t.Errorf("code=%q want model_not_found", e.Error.Code)
	}
	if e.Error.Param != nil {
		t.Errorf("param=%v want null", e.Error.Param)
	}
	if !strings.Contains(e.Error.Message, "service info not found") {
		t.Errorf("message=%q want upstream msg text", e.Error.Message)
	}
	if strings.Contains(e.Error.Message, "{") {
		t.Errorf("message 不应内嵌上游 JSON: %s", e.Error.Message)
	}
	if got := rec.Header().Get("X-Upstream-Request-Id"); got != "req-model-404" {
		t.Errorf("X-Upstream-Request-Id=%q want req-model-404", got)
	}
	if got := rec.Header().Get("X-Upstream-Code"); got != "11102" {
		t.Errorf("X-Upstream-Code=%q want 11102", got)
	}
	if calls != 1 {
		t.Errorf("upstream calls=%d want 1（11102 必须 fail-fast，不轮转）", calls)
	}
}

// TestChatAccountRestrictedReturns403AndCools 11140 明确风控（restricted due to
// unusual activity）必须：立即把账号硬冷却出池、最终回 403 permission_error /
// account_restricted，并优先使用上游中文 displayMsg。
func TestChatAccountRestrictedReturns403AndCools(t *testing.T) {
	calls := 0
	const body = `{"code":11140,"msg":"request illegal","requestId":"req-ban-1","displayMsg":{"en":"Your account has been restricted due to unusual activity","zh":"您的账号因异常活动被限制"}}`
	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		calls++
		return 403, body, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))

	if rec.Code != http.StatusForbidden {
		t.Fatalf("code=%d body=%s (want 403)", rec.Code, rec.Body)
	}
	e := decodeErrorEnvelope(t, rec)
	if e.Error.Type != "permission_error" {
		t.Errorf("type=%q want permission_error", e.Error.Type)
	}
	if e.Error.Code != "account_restricted" {
		t.Errorf("code=%q want account_restricted", e.Error.Code)
	}
	if e.Error.Message != "您的账号因异常活动被限制" {
		t.Errorf("message=%q want 上游中文 displayMsg", e.Error.Message)
	}
	if got := rec.Header().Get("X-Upstream-Request-Id"); got != "req-ban-1" {
		t.Errorf("X-Upstream-Request-Id=%q want req-ban-1", got)
	}

	st, _ := p.Status("u1")
	if !st.Cooling || st.Disabled {
		t.Fatalf("风控号应硬冷却出池（不禁用，留恢复窗口）: %+v", st)
	}
	if st.CoolKind != "hard_credit" {
		t.Errorf("cool_kind=%q want hard_credit", st.CoolKind)
	}
	if st.CoolRemaining < int64((accountRestrictedCooldown-time.Minute)/time.Second) {
		t.Errorf("cool_remaining_sec=%d want ~%d", st.CoolRemaining, int64(accountRestrictedCooldown/time.Second))
	}

	// 冷却期内不得再打上游：第二次请求本地无号可选中 → 503。
	before := calls
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("second code=%d body=%s (want 503 no healthy account)", rec2.Code, rec2.Body)
	}
	if calls != before {
		t.Errorf("冷却中账号不应再次命中上游: calls=%d want %d", calls, before)
	}
}

// TestChatSoftRate429CarriesRetryHeaders 6004 限流必须回标准 429
// rate_limit_error / rate_limit_exceeded，message 保留上游重置文案，并带
// Retry-After / X-RateLimit-Reset / X-RateLimit-Remaining 头。
func TestChatSoftRate429CarriesRetryHeaders(t *testing.T) {
	reset := time.Now().Add(35 * time.Minute)
	ts := reset.In(upstream.SoftRateResetLoc()).Format("2006-01-02 15:04:05")
	const bodyPrefix = `{"code":6004,"msg":"您的使用量已超出频率限制，将在 `
	const bodySuffix = ` UTC+8 重置，您也可以切换其他模型继续使用。","requestId":"req-rl-1"}`
	body := bodyPrefix + ts + bodySuffix

	up := newFakeUpstream(t, func(authz string) (int, string, bool) {
		return 429, body, false
	})
	p := testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999})
	h := NewHandler(Config{Pool: p, Upstream: up, SoftCooldown: 600 * time.Second})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"glm-5.2","messages":[]}`)))

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("code=%d body=%s (want 429)", rec.Code, rec.Body)
	}
	e := decodeErrorEnvelope(t, rec)
	if e.Error.Type != "rate_limit_error" {
		t.Errorf("type=%q want rate_limit_error", e.Error.Type)
	}
	if e.Error.Code != "rate_limit_exceeded" {
		t.Errorf("code=%q want rate_limit_exceeded", e.Error.Code)
	}
	if !strings.Contains(e.Error.Message, "您的使用量已超出频率限制") {
		t.Errorf("message=%q want 上游重置文案", e.Error.Message)
	}
	if strings.Contains(e.Error.Message, "{") {
		t.Errorf("message 不应内嵌上游 JSON: %s", e.Error.Message)
	}
	if got := rec.Header().Get("X-Upstream-Request-Id"); got != "req-rl-1" {
		t.Errorf("X-Upstream-Request-Id=%q want req-rl-1", got)
	}

	ra := rec.Header().Get("Retry-After")
	if ra == "" {
		t.Fatal("Retry-After header missing")
	}
	sec, err := strconv.Atoi(ra)
	if err != nil || sec <= 0 {
		t.Errorf("Retry-After=%q want positive seconds", ra)
	}
	if want := int(time.Until(reset).Seconds()); sec < want-5 || sec > want+5 {
		t.Errorf("Retry-After=%d want ~%d", sec, want)
	}
	xr := rec.Header().Get("X-RateLimit-Reset")
	if xr == "" {
		t.Fatal("X-RateLimit-Reset header missing")
	}
	unix, err := strconv.ParseInt(xr, 10, 64)
	if err != nil {
		t.Fatalf("X-RateLimit-Reset=%q not int: %v", xr, err)
	}
	if d := unix - reset.Unix(); d < -2 || d > 2 {
		t.Errorf("X-RateLimit-Reset=%d want ~%d", unix, reset.Unix())
	}
	if got := rec.Header().Get("X-RateLimit-Remaining"); got != "0" {
		t.Errorf("X-RateLimit-Remaining=%q want 0", got)
	}
}
