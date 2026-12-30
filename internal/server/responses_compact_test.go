package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"workbuddy2api/internal/upstream"
)

// compactSSE 上游形态的 chat SSE：一句摘要 + usage。
const compactSSE = "data: {\"id\":\"chatcmpl-c1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"chatcmpl-c1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"已完成 A，当前在做 B。\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"chatcmpl-c1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":50,\"completion_tokens\":12,\"total_tokens\":62}}\n\n" +
	"data: [DONE]\n\n"

// newCompactHandler 构造测试用 handler。
func newCompactHandler(t *testing.T, up *upstream.Client, apiKey string) *Handler {
	t.Helper()
	return newResponsesHandler(t, up, apiKey)
}

func TestCompactReturnsCompactedResponse(t *testing.T) {
	up, sent := captureUpstream(t, compactSSE)
	h := newCompactHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses/compact", strings.NewReader(`{
		"model":"cn:glm-5.2",
		"instructions":"compress the conversation",
		"input":[
			{"type":"message","role":"user","content":[{"type":"input_text","text":"帮我修登录"}]},
			{"type":"message","role":"assistant","content":[{"type":"output_text","text":"已改完 handler"}]},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"再补个测试"}]}
		]
	}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("compact 必须非流式（application/json），got %q", ct)
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("响应不是 JSON: %v body=%s", err, rec.Body)
	}
	// 官方契约：object=response.compaction + output（用户消息列表 + 压缩项）+ usage
	if out["object"] != "response.compaction" {
		t.Errorf("object=%v", out["object"])
	}
	if id, _ := out["id"].(string); !strings.HasPrefix(id, "resp_") {
		t.Errorf("id=%v", out["id"])
	}
	output, ok := out["output"].([]any)
	if !ok || len(output) != 3 {
		t.Fatalf("output 应为 2 条用户消息 + 1 个压缩项，got %#v", out["output"])
	}
	if output[0].(map[string]any)["role"] != "user" || output[1].(map[string]any)["role"] != "user" {
		t.Errorf("前两项应为用户消息: %#v", output[:2])
	}
	item := output[2].(map[string]any)
	if item["type"] != "compaction" || item["encrypted_content"] == nil || item["encrypted_content"] == "" {
		t.Errorf("末项应为带载荷的 compaction 项: %#v", item)
	}
	usage, ok := out["usage"].(map[string]any)
	if !ok || usage["input_tokens"] != float64(50) || usage["output_tokens"] != float64(12) {
		t.Errorf("usage=%#v", out["usage"])
	}
	// 上游收到的必须是 chat 请求体：system=压缩指令、不含 tools、stream 非流式入口
	var body map[string]any
	if err := json.Unmarshal([]byte(sent()), &body); err != nil {
		t.Fatalf("上游 body 不是 JSON: %v (%s)", err, sent())
	}
	// instructions + 3 条 input 消息（user/assistant/user）→ 上游 4 条
	msgs := body["messages"].([]any)
	if len(msgs) != 4 {
		t.Fatalf("上游 messages 数=%d（应 4 = system + 3 条对话）: %#v", len(msgs), msgs)
	}
	if sys := msgs[0].(map[string]any); sys["role"] != "system" || sys["content"] != "compress the conversation" {
		t.Errorf("instructions 未转 system: %#v", sys)
	}
	if _, exists := body["tools"]; exists {
		t.Error("压缩请求不应带上 tools")
	}
	for _, k := range []string{"input", "instructions"} {
		if _, exists := body[k]; exists {
			t.Errorf("Responses 专有字段 %q 不应出现在上游 body", k)
		}
	}
}

func TestCompactRejectsStream(t *testing.T) {
	up, sent := captureUpstream(t, compactSSE)
	h := newCompactHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses/compact",
		strings.NewReader(`{"model":"m","input":"hi","stream":true}`)))
	if rec.Code != 400 {
		t.Fatalf("stream:true 应 400，got %d body=%s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "unary") {
		t.Errorf("错误信息应说明 unary: %s", rec.Body)
	}
	if sent() != "" {
		t.Error("用法错误不应触达上游（避免罚号）")
	}
}

func TestCompactRequiresAuthAndValidBody(t *testing.T) {
	// 无 key → 401，且不触达上游
	up, sent := captureUpstream(t, compactSSE)
	h := newCompactHandler(t, up, "secret")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses/compact",
		strings.NewReader(`{"model":"m","input":"hi"}`)))
	if rec.Code != 401 {
		t.Fatalf("无 key 应 401，got %d", rec.Code)
	}
	if sent() != "" {
		t.Error("鉴权失败不应触达上游")
	}

	// 合法 key + 缺 input → 400，且不触达上游
	h = newCompactHandler(t, up, "secret")
	rec = httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/responses/compact", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer secret")
	h.ServeHTTP(rec, req)
	if rec.Code != 400 {
		t.Fatalf("缺 input 应 400，got %d body=%s", rec.Code, rec.Body)
	}
	if sent() != "" {
		t.Error("请求体不合法不应触达上游")
	}
}

func TestCompactMethodRestricted(t *testing.T) {
	up, _ := captureUpstream(t, compactSSE)
	h := newCompactHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/responses/compact", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET 应 405，got %d", rec.Code)
	}
}

// TestCompactThenResponsesRoundTrip 核心闭环（HTTP 层）：
// compact 的 output 被客户端原样作为下一轮 /v1/responses 的 input 回传时，摘要必须
// 被还原进发给上游的 messages（否则压缩后的历史全丢，模型什么上下文都没有）。
func TestCompactThenResponsesRoundTrip(t *testing.T) {
	// 第一步：compact
	up1, _ := captureUpstream(t, compactSSE)
	h1 := newCompactHandler(t, up1, "")
	rec := httptest.NewRecorder()
	h1.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses/compact", strings.NewReader(`{
		"model":"cn:glm-5.2",
		"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"最初的请求"}]}]
	}`)))
	if rec.Code != 200 {
		t.Fatalf("compact code=%d body=%s", rec.Code, rec.Body)
	}
	var compacted map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &compacted); err != nil {
		t.Fatalf("compact 响应不是 JSON: %v", err)
	}

	// 第二步：客户端把 output 原样作为下一轮 input（再追加新消息）
	nextInput := append([]any{}, compacted["output"].([]any)...)
	nextInput = append(nextInput, map[string]any{
		"type": "message", "role": "user", "content": "继续",
	})
	nextReq, _ := json.Marshal(map[string]any{"model": "cn:glm-5.2", "input": nextInput})

	up2, sent2 := captureUpstream(t, responsesSSE)
	h2 := newResponsesHandler(t, up2, "")
	rec2 := httptest.NewRecorder()
	h2.ServeHTTP(rec2, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(string(nextReq))))
	if rec2.Code != 200 {
		t.Fatalf("responses code=%d body=%s", rec2.Code, rec2.Body)
	}

	var body map[string]any
	if err := json.Unmarshal([]byte(sent2()), &body); err != nil {
		t.Fatalf("上游 body: %v", err)
	}
	msgs := body["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("上游 messages 应为 3 条（保留消息+摘要+新消息），got %d: %#v", len(msgs), msgs)
	}
	if c := msgs[0].(map[string]any)["content"]; c != "最初的请求" {
		t.Errorf("保留的用户消息丢失: %#v", msgs[0])
	}
	summaryMsg, _ := msgs[1].(map[string]any)["content"].(string)
	if !strings.Contains(summaryMsg, "已完成 A，当前在做 B。") {
		t.Errorf("压缩摘要未还原进上下文: %q", summaryMsg)
	}
	if c := msgs[2].(map[string]any)["content"]; c != "继续" {
		t.Errorf("新消息应在摘要之后: %#v", msgs[2])
	}
}
