package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"workbuddy2api/internal/auth"
	"workbuddy2api/internal/pool"
	"workbuddy2api/internal/upstream"
)

// captureUpstream 返回一个会把上游收到的请求体记录下来并按需回流的 upstream.Client。
// 用于断言「responses 请求确实被转换成了 chat 请求体」这一关键契约。
func captureUpstream(t *testing.T, body string) (*upstream.Client, func() string) {
	t.Helper()
	var mu sync.Mutex
	var got string
	client := &upstream.Client{
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			mu.Lock()
			got = string(raw)
			mu.Unlock()
			return &http.Response{
				StatusCode: 200,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})},
		ChatBaseCN:    "https://fake.example",
		BillingBaseCN: "https://fake.example",
	}
	return client, func() string {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
}

// responsesSSE 上游形态的 chat SSE：正文 + usage 末帧。
const responsesSSE = "data: {\"id\":\"chatcmpl-r1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"chatcmpl-r1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你好\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"chatcmpl-r1\",\"object\":\"chat.completion.chunk\",\"created\":1753600000,\"model\":\"glm-5.2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2,\"total_tokens\":9}}\n\n" +
	"data: [DONE]\n\n"

func newResponsesHandler(t *testing.T, up *upstream.Client, apiKey string) *Handler {
	t.Helper()
	return NewHandler(Config{
		Pool:     testPoolWith(&auth.Auth{UID: "u1", AccessToken: "at1", ExpiresAt: 9999999999}),
		Upstream: up,
		APIKey:   apiKey,
	})
}

func TestResponsesNonStreamReturnsResponsesObject(t *testing.T) {
	up, _ := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "")
	req := httptest.NewRequest("POST", "/v1/responses",
		strings.NewReader(`{"model":"glm-5.2","input":"hi"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("content-type=%q", ct)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("not json: %v body=%s", err, rec.Body)
	}
	if resp["object"] != "response" {
		t.Errorf("object=%v", resp["object"])
	}
	if resp["status"] != "completed" {
		t.Errorf("status=%v", resp["status"])
	}
	if resp["id"] != "chatcmpl-r1" {
		t.Errorf("id 应取上游 id: %v", resp["id"])
	}
	output, ok := resp["output"].([]any)
	if !ok || len(output) != 1 {
		t.Fatalf("output=%#v", resp["output"])
	}
	item := output[0].(map[string]any)
	if item["type"] != "message" {
		t.Errorf("output[0].type=%v", item["type"])
	}
	content := item["content"].([]any)[0].(map[string]any)
	if content["type"] != "output_text" || content["text"] != "你好" {
		t.Errorf("content=%#v", content)
	}
	usage := resp["usage"].(map[string]any)
	if usage["input_tokens"] != float64(7) || usage["output_tokens"] != float64(2) {
		t.Errorf("usage=%#v", usage)
	}
	// 关键：chat 形态字段不得泄漏到 Responses 响应里。
	if _, exists := resp["choices"]; exists {
		t.Error("Responses 对象不应包含 choices")
	}
	if _, exists := resp["object"]; !exists || resp["object"] == "chat.completion" {
		t.Error("object 必须是 response")
	}
}

func TestResponsesStreamReturnsResponsesEvents(t *testing.T) {
	up, _ := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "")
	req := httptest.NewRequest("POST", "/v1/responses",
		strings.NewReader(`{"model":"glm-5.2","input":"hi","stream":true}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type=%q", ct)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"event: response.created",
		"event: response.output_item.added",
		"event: response.output_text.delta",
		"event: response.output_text.done",
		"event: response.output_item.done",
		"event: response.completed",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("缺事件 %q\nbody=%s", want, body)
		}
	}
	// Responses 流不得出现 chat 形态的 data 帧。
	if strings.Contains(body, `"object":"chat.completion.chunk"`) {
		t.Error("不应把 chat 分片透传给 Responses 客户端")
	}
	if strings.Contains(body, `"choices":[`) {
		t.Error("不应出现 chat choices 帧")
	}
	// 顺序：created 最先、completed 最后。
	if strings.Index(body, "event: response.created") > strings.Index(body, "event: response.completed") {
		t.Error("response.created 必须早于 response.completed")
	}
}

func TestResponsesConvertsUpstreamChatBody(t *testing.T) {
	// 契约核心：发给上游的必须是 chat 请求体（messages/tools 已就位），
	// 且 model 已剥去网关侧 prefix 语义、tools 已转为嵌套形态。
	up, sent := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "")
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{
		"model":"cn:glm-5.2",
		"instructions":"be terse",
		"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"读文件"}]}],
		"tools":[{"type":"function","name":"read_file","description":"r","parameters":{"type":"object"}}],
		"tool_choice":"auto",
		"max_output_tokens":512,
		"reasoning":{"effort":"low"},
		"stream":true
	}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}

	var body map[string]any
	if err := json.Unmarshal([]byte(sent()), &body); err != nil {
		t.Fatalf("上游 body 不是 JSON: %v (%s)", err, sent())
	}
	msgs, ok := body["messages"].([]any)
	if !ok || len(msgs) != 2 {
		t.Fatalf("messages=%#v", body["messages"])
	}
	sys := msgs[0].(map[string]any)
	if sys["role"] != "system" || sys["content"] != "be terse" {
		t.Errorf("instructions 未转 system: %#v", sys)
	}
	user := msgs[1].(map[string]any)
	if user["role"] != "user" || user["content"] != "读文件" {
		t.Errorf("input 未转 user: %#v", user)
	}
	tools, ok := body["tools"].([]any)
	if !ok || len(tools) != 1 {
		t.Fatalf("tools=%#v", body["tools"])
	}
	if _, ok := tools[0].(map[string]any)["function"]; !ok {
		t.Errorf("tools 未转为 chat 嵌套形态: %#v", tools[0])
	}
	if body["tool_choice"] != "auto" {
		t.Errorf("tool_choice=%#v", body["tool_choice"])
	}
	if body["max_tokens"] != float64(512) {
		t.Errorf("max_output_tokens 未映射为 max_tokens: %#v", body["max_tokens"])
	}
	if body["reasoning_effort"] != "low" {
		t.Errorf("reasoning.effort 未映射: %#v", body["reasoning_effort"])
	}
	if body["stream"] != true {
		t.Errorf("stream 未透传: %#v", body["stream"])
	}
	// 上游只认 messages：Responses 专有字段不得出现在出站 body 里。
	for _, k := range []string{"input", "instructions", "max_output_tokens", "reasoning"} {
		if _, exists := body[k]; exists {
			t.Errorf("Responses 专有字段 %q 不应出现在上游 body", k)
		}
	}
}

func TestResponsesRequiresAuth(t *testing.T) {
	up, sent := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "secret")
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"m","input":"hi"}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Fatalf("无 key 应 401，got %d body=%s", rec.Code, rec.Body)
	}
	if sent() != "" {
		t.Error("鉴权失败不得触达上游")
	}

	req = httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"m","input":"hi"}`))
	req.Header.Set("Authorization", "Bearer secret")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("正确 key 应 200，got %d body=%s", rec.Code, rec.Body)
	}
}

func TestResponsesInvalidRequestReturns400WithoutUpstream(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"缺 model", `{"input":"hi"}`, "model is required"},
		{"缺 input", `{"model":"m"}`, "input is required"},
		{"无状态字段无 input", `{"model":"m","previous_response_id":"resp_1"}`, "previous_response_id is not supported"},
		{"非法 JSON", `{"model":`, "invalid JSON body"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			up, sent := captureUpstream(t, responsesSSE)
			h := newResponsesHandler(t, up, "")
			req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(c.body))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != 400 {
				t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
			}
			var resp map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("错误响应不是 JSON: %v (%s)", err, rec.Body)
			}
			e := resp["error"].(map[string]any)
			if e["code"] != "invalid_request" {
				t.Errorf("error.code=%v", e["code"])
			}
			if msg := e["message"].(string); !strings.Contains(msg, c.want) {
				t.Errorf("error.message=%q want contains %q", msg, c.want)
			}
			if sent() != "" {
				t.Error("请求体不合法时不得触达上游（避免罚号轮空）")
			}
		})
	}
}

func TestResponsesOversizedBodyReturns413(t *testing.T) {
	up, sent := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "")
	h.cfg.MaxBodyBytes = 256
	big := strings.Repeat("a", 512)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses",
		strings.NewReader(`{"model":"m","input":"`+big+`"}`)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	if sent() != "" {
		t.Error("超限请求不得触达上游")
	}
}

func TestResponsesUpstreamFailurePassesThroughOpenAIError(t *testing.T) {
	// 上游 4xx/5xx：按既有错误策略透传（Responses 客户端同样消费 OpenAI 错误信封）。
	up := newFakeUpstream(t, func(string) (int, string, bool) {
		return 400, `{"code":11101,"msg":"invalid params"}`, false
	})
	h := newResponsesHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses",
		strings.NewReader(`{"model":"m","input":"hi"}`)))
	if rec.Code == 200 {
		t.Fatalf("上游 400 时不应回 200: body=%s", rec.Body)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "invalid params") {
		t.Errorf("标准 error.message 应携带上游 msg: %s", body)
	}
	if strings.Contains(body, `"code":11101`) {
		t.Errorf("message 不应再内嵌整段上游 JSON: %s", body)
	}
	if got := rec.Header().Get("X-Upstream-Code"); got != "11101" {
		t.Errorf("X-Upstream-Code=%q want 11101", got)
	}
}

func TestResponsesNoHealthyAccountReturns503(t *testing.T) {
	up, _ := captureUpstream(t, responsesSSE)
	h := NewHandler(Config{Pool: testPoolWith(), Upstream: up})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses",
		strings.NewReader(`{"model":"m","input":"hi"}`)))
	if rec.Code != 503 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var resp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	e := resp["error"].(map[string]any)
	if e["code"] != "no_healthy_account" {
		t.Errorf("error.code=%v", e["code"])
	}
}

func TestResponsesRouteRegisteredAndMethodRestricted(t *testing.T) {
	// 路由存在（GET 应 405 而非 404），且 /v1/responses/compact 有意未实现 → 404。
	up, _ := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/responses", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /v1/responses 应 405，got %d", rec.Code)
	}
	// compact 已实现（兼容老版本客户端的 Remote v1 协议）：返回结构合法的
	// CompactedResponse，而不是 404。详细契约见 responses_compact_test.go。
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses/compact",
		strings.NewReader(`{"model":"m","input":"hi"}`)))
	if rec.Code != 200 {
		t.Fatalf("/v1/responses/compact 应 200，got %d body=%s", rec.Code, rec.Body)
	}
	var compacted map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &compacted); err != nil {
		t.Fatalf("compact 响应不是 JSON: %v", err)
	}
	if compacted["object"] != "response.compaction" {
		t.Errorf("object=%v", compacted["object"])
	}
}

func TestChatPathUnaffectedByResponsesRefactor(t *testing.T) {
	// 回归护栏：relay 重构后 chat 协议的输出形态必须与重构前一致（chat 分片直通）。
	up, _ := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"object":"chat.completion.chunk"`) {
		t.Errorf("chat 流式必须仍是 chat 分片: %s", body)
	}
	if strings.Contains(body, "event: response.") {
		t.Error("chat 路径不得出现 Responses 事件")
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d", rec.Code)
	}
	var resp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp["object"] != "chat.completion" {
		t.Errorf("chat 非流式必须仍是 chat.completion: %#v", resp["object"])
	}
}

// 保证未使用变量不触发编译错误（captureUpstream 在部分用例里只用上游客户端）。
var _ = pool.New

func TestResponsesMultiTurnToolRoundTrip(t *testing.T) {
	// Codex 多轮工具往返：input 里带上一轮的 function_call 与 function_call_output，
	// 必须还原成 chat 的 assistant(tool_calls) + tool 消息（否则上游因配对不完整报 400）。
	up, sent := captureUpstream(t, responsesSSE)
	h := newResponsesHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{
		"model":"cn:glm-5.2",
		"input":[
			{"type":"message","role":"user","content":[{"type":"input_text","text":"读 /etc/hostname"}]},
			{"type":"function_call","call_id":"call_1","name":"read_file","arguments":"{\"path\":\"/etc/hostname\"}"},
			{"type":"function_call_output","call_id":"call_1","output":"vm-host"},
			{"type":"message","role":"user","content":[{"type":"input_text","text":"总结一下"}]}
		]
	}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(sent()), &body); err != nil {
		t.Fatalf("上游 body: %v", err)
	}
	msgs := body["messages"].([]any)
	if len(msgs) != 4 {
		t.Fatalf("messages 数 = %d: %#v", len(msgs), msgs)
	}
	asst := msgs[1].(map[string]any)
	if asst["role"] != "assistant" {
		t.Fatalf("第 2 条应为 assistant: %#v", asst)
	}
	tcs := asst["tool_calls"].([]any)
	if len(tcs) != 1 {
		t.Fatalf("tool_calls = %#v", asst["tool_calls"])
	}
	if tcs[0].(map[string]any)["id"] != "call_1" {
		t.Errorf("tool_call id = %#v", tcs[0])
	}
	tool := msgs[2].(map[string]any)
	if tool["role"] != "tool" || tool["tool_call_id"] != "call_1" || tool["content"] != "vm-host" {
		t.Errorf("tool 消息 = %#v", tool)
	}
	// 配对完整性：每条 tool 消息前必须有带同名 tool_call 的 assistant，
	// 否则上游 tool_pairing 清理会删掉整段历史。
	if msgs[3].(map[string]any)["role"] != "user" {
		t.Errorf("第 4 条应为 user: %#v", msgs[3])
	}
}

func TestResponsesStreamToolCallArgumentsAccumulate(t *testing.T) {
	// 端到端：上游逐字符下发参数 → Responses 增量必须能无损拼回完整 JSON。
	const upstreamArgs = `{"path":"/etc/hostname"}`
	frames := []string{
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read_file","arguments":""}}]},"finish_reason":null}]}`,
	}
	for _, ch := range strings.SplitAfter(upstreamArgs, "") {
		if ch == "" {
			continue
		}
		frames = append(frames, `{"id":"c1","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"`+escapeJSON(ch)+`"}}]},"finish_reason":null}]}`)
	}
	frames = append(frames, `{"id":"c1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`)

	up, _ := captureUpstream(t, chatSSEFrom(frames))
	h := newResponsesHandler(t, up, "")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/responses",
		strings.NewReader(`{"model":"m","input":"read","tools":[{"type":"function","name":"read_file"}],"stream":true}`)))
	if rec.Code != 200 {
		t.Fatalf("code=%d body=%s", rec.Code, rec.Body)
	}
	var args strings.Builder
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			continue
		}
		var p map[string]any
		if err := json.Unmarshal([]byte(payload), &p); err != nil {
			continue
		}
		if p["type"] == "response.function_call_arguments.delta" {
			args.WriteString(p["delta"].(string))
		}
	}
	if args.String() != upstreamArgs {
		t.Fatalf("参数累积错误:\n got=%q\nwant=%q", args.String(), upstreamArgs)
	}
}

// escapeJSON 把单个字符转义为可嵌入 JSON 字符串字面量的形式。
func escapeJSON(s string) string {
	b, _ := json.Marshal(s)
	return string(b[1 : len(b)-1])
}

// chatSSEFrom 把已序列化的分片拼成上游 SSE 文本。
func chatSSEFrom(frames []string) string {
	var b strings.Builder
	for _, f := range frames {
		b.WriteString("data: " + f + "\n\n")
	}
	b.WriteString("data: [DONE]\n\n")
	return b.String()
}
