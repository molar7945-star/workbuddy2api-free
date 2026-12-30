package responses

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

// throughJSON 把原生 map 走一遍 JSON 编解码：既校验可序列化，也把所有数字
// 归一到 float64，避免测试拿 Go 原生类型（int64/int）与 JSON 解码结果比对时
// 产生与线上无关的失败。FromChatCompletion 返回的原生 map 用它比对更贴近真实。
func throughJSON(t *testing.T, v any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return m
}

// chatSSE 拼装上游形态的 chat SSE（即 upstream.Stream 写出的规范化分片）。
func chatSSE(frames ...string) string {
	var b strings.Builder
	for _, f := range frames {
		b.WriteString("data: " + f + "\n\n")
	}
	b.WriteString("data: [DONE]\n\n")
	return b.String()
}

// eventTypes 从 Responses SSE 文本里抽取事件名序列。
func eventTypes(body string) []string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "event: ") {
			out = append(out, strings.TrimPrefix(line, "event: "))
		}
	}
	return out
}

// eventPayloads 解析每个事件的 data JSON（按出现顺序）。
func eventPayloads(t *testing.T, body string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		raw := strings.TrimPrefix(line, "data: ")
		if raw == "[DONE]" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatalf("bad event data %q: %v", raw, err)
		}
		out = append(out, m)
	}
	return out
}

func firstEventOf(t *testing.T, payloads []map[string]any, name string) map[string]any {
	t.Helper()
	for _, p := range payloads {
		if p["type"] == name {
			return p
		}
	}
	t.Fatalf("event %s not found in %v", name, typesOf(payloads))
	return nil
}

func typesOf(payloads []map[string]any) []string {
	out := make([]string, 0, len(payloads))
	for _, p := range payloads {
		out = append(out, str(p["type"]))
	}
	return out
}

// runStream 用给定上游分片跑一次 WriteStream。
func runStream(t *testing.T, meta Meta, sse string) (string, []map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	if err := WriteStream(rec, strings.NewReader(sse), meta); err != nil {
		t.Fatalf("WriteStream error: %v", err)
	}
	body := rec.Body.String()
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type = %q", ct)
	}
	return body, eventPayloads(t, body)
}

func TestWriteStreamTextOnlyChain(t *testing.T) {
	sse := chatSSE(
		`{"id":"chatcmpl-1","object":"chat.completion.chunk","created":1753600000,"model":"glm-5.2","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`,
		`{"id":"chatcmpl-1","object":"chat.completion.chunk","created":1753600000,"model":"glm-5.2","choices":[{"index":0,"delta":{"content":"你"},"finish_reason":null}]}`,
		`{"id":"chatcmpl-1","object":"chat.completion.chunk","created":1753600000,"model":"glm-5.2","choices":[{"index":0,"delta":{"content":"好"},"finish_reason":null}]}`,
		`{"id":"chatcmpl-1","object":"chat.completion.chunk","created":1753600000,"model":"glm-5.2","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`,
	)
	_, payloads := runStream(t, Meta{Model: "cn:glm-5.2"}, sse)
	got := typesOf(payloads)
	want := []string{
		eventCreated,
		eventOutputItemAdded,
		eventOutputTextDelta,
		eventOutputTextDelta,
		eventOutputTextDone,
		eventOutputItemDone,
		eventCompleted,
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("事件序列不对\n got=%v\nwant=%v", got, want)
	}

	// response.created 必须带 response id 与 in_progress 状态。
	created := firstEventOf(t, payloads, eventCreated)
	if created["sequence_number"] != float64(0) {
		t.Errorf("首个事件 sequence_number 应为 0: %v", created["sequence_number"])
	}
	respObj := created["response"].(map[string]any)
	if respObj["id"] != "chatcmpl-1" || respObj["status"] != "in_progress" || respObj["object"] != "response" {
		t.Errorf("created.response = %#v", respObj)
	}
	if respObj["model"] != "glm-5.2" {
		t.Errorf("model 应取上游回报值: %v", respObj["model"])
	}

	// 文本增量载荷需带 item_id/output_index/content_index。
	delta := firstEventOf(t, payloads, eventOutputTextDelta)
	for _, k := range []string{"item_id", "output_index", "content_index", "delta"} {
		if _, ok := delta[k]; !ok {
			t.Errorf("delta 缺字段 %s: %#v", k, delta)
		}
	}
	if delta["item_id"] != "chatcmpl-1_msg_0" {
		t.Errorf("item_id = %v", delta["item_id"])
	}

	// output_text.done 汇总全文。
	done := firstEventOf(t, payloads, eventOutputTextDone)
	if done["text"] != "你好" {
		t.Errorf("done.text = %v", done["text"])
	}

	// completed 必须带完整 output 与 usage。
	completed := firstEventOf(t, payloads, eventCompleted)
	final := completed["response"].(map[string]any)
	if final["status"] != "completed" {
		t.Errorf("status = %v", final["status"])
	}
	output := final["output"].([]any)
	if len(output) != 1 {
		t.Fatalf("output 项数 = %d: %#v", len(output), output)
	}
	item := output[0].(map[string]any)
	if item["type"] != "message" || item["role"] != "assistant" {
		t.Errorf("output[0] = %#v", item)
	}
	content := item["content"].([]any)[0].(map[string]any)
	if content["type"] != "output_text" || content["text"] != "你好" {
		t.Errorf("content = %#v", content)
	}
	usage := final["usage"].(map[string]any)
	if usage["input_tokens"] != float64(3) || usage["output_tokens"] != float64(2) || usage["total_tokens"] != float64(5) {
		t.Errorf("usage = %#v", usage)
	}
}

func TestWriteStreamSequenceNumbersAreStrictlyIncreasing(t *testing.T) {
	sse := chatSSE(
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"reasoning_content":"想"}}]}`,
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"content":"答"}}]}`,
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	prev := -1
	for _, p := range payloads {
		v, ok := p["sequence_number"].(float64)
		if !ok {
			t.Fatalf("事件缺 sequence_number: %#v", p)
		}
		if int(v) <= prev {
			t.Fatalf("sequence_number 非严格递增: %v after %d", v, prev)
		}
		prev = int(v)
	}
}

func TestWriteStreamReasoningThenTextChain(t *testing.T) {
	sse := chatSSE(
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"reasoning_content":"思考"}}]}`,
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"content":"答案"}}]}`,
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	got := typesOf(payloads)
	// 逐项推进：reasoning 先完整收尾（done + item.done），再打开 message，
	// 保证每个 output_index 的事件不交错（客户端按 output_index 归并时更稳）。
	want := []string{
		eventCreated,
		eventOutputItemAdded,       // reasoning
		eventReasoningSummaryDelta, // 思考
		eventReasoningSummaryDone,
		eventOutputItemDone,
		eventOutputItemAdded, // message
		eventOutputTextDelta,
		eventOutputTextDone,
		eventOutputItemDone,
		eventCompleted,
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("事件序列不对\n got=%v\nwant=%v", got, want)
	}
	// reasoning 项带 summary_text 结构（Codex 依赖该结构解析思考内容）。
	added := payloads[1]["item"].(map[string]any)
	if added["type"] != "reasoning" || added["id"] != "c1_reasoning_0" {
		t.Errorf("reasoning item = %#v", added)
	}
	final := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	output := final["output"].([]any)
	if len(output) != 2 {
		t.Fatalf("output 应含 reasoning + message: %#v", output)
	}
	sum := output[0].(map[string]any)["summary"].([]any)[0].(map[string]any)
	if sum["type"] != "summary_text" || sum["text"] != "思考" {
		t.Errorf("summary = %#v", sum)
	}
	if output[0].(map[string]any)["status"] != "completed" {
		t.Errorf("reasoning status = %v", output[0].(map[string]any)["status"])
	}
}

// chunk 构造一个上游 chat 分片并序列化（避免手写 JSON 转义错误）。
func chunk(fields map[string]any) string {
	base := map[string]any{"id": "c1", "model": "m", "object": "chat.completion.chunk"}
	for k, v := range fields {
		base[k] = v
	}
	raw, _ := json.Marshal(base)
	return string(raw)
}

// deltaFrame 构造 choices[0].delta = delta 的分片。
func deltaFrame(delta map[string]any) string {
	return chunk(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": nil}}})
}

// doneFrame 构造 finish_reason（可带 usage）的分片。
func doneFrame(finish string, usage map[string]any) string {
	f := map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": finish}}}
	if usage != nil {
		f["usage"] = usage
	}
	return chunk(f)
}

// toolDelta 构造一次 tool_calls 增量（arguments 是「已解码」的真实参数文本，
// 序列化交给 json.Marshal，无需关心转义）。
func toolDelta(index int, id, name, args string) string {
	fn := map[string]any{}
	if name != "" {
		fn["name"] = name
	}
	if args != "" {
		fn["arguments"] = args
	}
	tc := map[string]any{"index": index, "function": fn}
	if id != "" {
		tc["id"] = id
		tc["type"] = "function"
	}
	return deltaFrame(map[string]any{"tool_calls": []any{tc}})
}

func TestWriteStreamToolCallChain(t *testing.T) {
	const wantArgs = `{"path":"/a"}`
	sse := chatSSE(
		deltaFrame(map[string]any{"role": "assistant"}),
		// 首片带 id/name + 参数前半
		toolDelta(0, "call_1", "read_file", `{"path"`),
		// 续片只带参数后半（跨片累积）
		toolDelta(0, "", "", `:"/a"}`),
		doneFrame("tool_calls", map[string]any{"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}),
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	got := typesOf(payloads)
	want := []string{
		eventCreated,
		eventOutputItemAdded, // function_call
		eventFunctionArgsDelta,
		eventFunctionArgsDelta,
		eventFunctionArgsDone,
		eventOutputItemDone,
		eventCompleted,
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("事件序列不对: got=%v want=%v", got, want)
	}
	added := payloads[1]["item"].(map[string]any)
	if added["type"] != "function_call" || added["name"] != "read_file" || added["call_id"] != "call_1" || added["id"] != "call_1" {
		t.Errorf("function_call item = %#v", added)
	}
	// 参数跨片累积：每片各发一次 delta，done 事件与末态给完整 arguments。
	deltas := []string{}
	for _, p := range payloads {
		if p["type"] == eventFunctionArgsDelta {
			deltas = append(deltas, str(p["delta"]))
		}
	}
	if strings.Join(deltas, "") != wantArgs {
		t.Errorf("delta 累积 = %q want %q", strings.Join(deltas, ""), wantArgs)
	}
	done := firstEventOf(t, payloads, eventFunctionArgsDone)
	if done["arguments"] != wantArgs {
		t.Errorf("arguments = %q want %q", done["arguments"], wantArgs)
	}
	final := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	item := final["output"].([]any)[0].(map[string]any)
	if item["type"] != "function_call" || item["arguments"] != wantArgs || item["status"] != "completed" {
		t.Errorf("final item = %#v", item)
	}
}

func TestWriteStreamToolCallArgumentsObjectPassThrough(t *testing.T) {
	// 上游 arguments 已是完整 JSON 字符串：不得二次转义或改写。
	const args = `{"a":1,"b":"x"}`
	sse := chatSSE(
		toolDelta(0, "call_9", "f", args),
		doneFrame("tool_calls", nil),
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	final := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	item := final["output"].([]any)[0].(map[string]any)
	if item["arguments"] != args {
		t.Errorf("arguments = %q want %q", item["arguments"], args)
	}
}

func TestWriteStreamParallelToolCalls(t *testing.T) {
	// 并行工具调用：两个 index 各自成为独立输出项，且都能在末态输出中出现。
	sse := chatSSE(
		toolDelta(0, "call_a", "a", `{}`),
		toolDelta(1, "call_b", "b", `{}`),
		doneFrame("tool_calls", nil),
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	final := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	output := final["output"].([]any)
	if len(output) != 2 {
		t.Fatalf("并行工具调用应有 2 个输出项: %#v", output)
	}
	names := []string{
		output[0].(map[string]any)["name"].(string),
		output[1].(map[string]any)["name"].(string),
	}
	if names[0] != "a" || names[1] != "b" {
		t.Errorf("names = %v", names)
	}
	// 两个项的 output_index 必须不同（否则 Codex 归并会丢一次调用）。
	idx0 := float64(-1)
	for _, p := range payloads {
		if p["type"] == eventOutputItemAdded {
			if idx0 < 0 {
				idx0 = p["output_index"].(float64)
			} else if p["output_index"].(float64) == idx0 {
				t.Errorf("两个工具项 output_index 相同: %v", p["output_index"])
			}
		}
	}
}

func TestWriteStreamToolCallWithoutArgumentsStillEmitsItem(t *testing.T) {
	// 只有 id/name、没有 arguments 片（上游偶发）：仍必须产出输出项，
	// 否则该次工具调用在 Responses 侧彻底消失。
	sse := chatSSE(
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_z","type":"function","function":{"name":"noop"}}]},"finish_reason":null}]}`,
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	got := typesOf(payloads)
	for _, want := range []string{eventOutputItemAdded, eventFunctionArgsDone, eventOutputItemDone, eventCompleted} {
		found := false
		for _, g := range got {
			if g == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("缺事件 %s: %v", want, got)
		}
	}
	final := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	item := final["output"].([]any)[0].(map[string]any)
	if item["name"] != "noop" || item["arguments"] != "" {
		t.Errorf("item = %#v", item)
	}
}

func TestWriteStreamLengthFinishMarksIncomplete(t *testing.T) {
	sse := chatSSE(
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"content":"部分"}}]}`,
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"length"}]}`,
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	final := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	if final["status"] != "incomplete" {
		t.Errorf("status = %v", final["status"])
	}
	det, ok := final["incomplete_details"].(map[string]any)
	if !ok || det["reason"] != "max_output_tokens" {
		t.Errorf("incomplete_details = %#v", final["incomplete_details"])
	}
	// 已产出的文本仍需保留（不能因截断丢内容）。
	if len(final["output"].([]any)) != 1 {
		t.Errorf("截断时仍应保留已产出项: %#v", final["output"])
	}
}

func TestWriteStreamUpstreamErrorFrameBecomesFailed(t *testing.T) {
	sse := chatSSE(
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"content":"x"}}]}`,
		`{"error":{"message":"rate limited","type":"upstream_error","code":"6004"}}`,
	)
	rec := httptest.NewRecorder()
	_ = WriteStream(rec, strings.NewReader(sse), Meta{Model: "m"})
	payloads := eventPayloads(t, rec.Body.String())
	failed := firstEventOf(t, payloads, eventFailed)
	resp := failed["response"].(map[string]any)
	if resp["status"] != "failed" {
		t.Errorf("status = %v", resp["status"])
	}
	e := resp["error"].(map[string]any)
	if e["message"] != "rate limited" || e["code"] != "6004" {
		t.Errorf("error = %#v", e)
	}
}

func TestWriteStreamEmptyBecomesFailed(t *testing.T) {
	rec := httptest.NewRecorder()
	// upstream.Stream 对空流会写一帧 error + [DONE]；这里模拟同样的形态。
	err := WriteStream(rec, strings.NewReader("data: [DONE]\n\n"), Meta{Model: "m"})
	if err == nil {
		t.Fatal("空流应返回 error 供调用方记录")
	}
	payloads := eventPayloads(t, rec.Body.String())
	if _, ok := payloads[len(payloads)-1]["response"]; !ok {
		t.Fatalf("末尾应为带 response 的事件: %#v", payloads)
	}
	if typesOf(payloads)[len(payloads)-1] != eventFailed {
		t.Fatalf("空流应以 response.failed 收尾: %v", typesOf(payloads))
	}
}

func TestWriteStreamModelFallbackToRequested(t *testing.T) {
	// 上游分片不带 model 时用客户端请求名兜底（不能空 model 让 Codex 解析失败）。
	sse := chatSSE(`{"id":"c1","choices":[{"index":0,"delta":{"content":"x"}}]}`)
	_, payloads := runStream(t, Meta{Model: "cn:glm-5.3-flash"}, sse)
	final := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	if final["model"] != "cn:glm-5.3-flash" {
		t.Errorf("model = %v", final["model"])
	}
	if final["id"] != "c1" {
		t.Errorf("id = %v", final["id"])
	}
}

func TestWriteStreamUsageCacheAndReasoningDetails(t *testing.T) {
	sse := chatSSE(
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{"content":"x"}}]}`,
		`{"id":"c1","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":20,"total_tokens":120,"prompt_cache_hit_tokens":80,"completion_thinking_tokens":7}}`,
	)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	usage := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)["usage"].(map[string]any)
	if usage["input_tokens"] != float64(100) || usage["output_tokens"] != float64(20) {
		t.Errorf("usage = %#v", usage)
	}
	if d, ok := usage["input_tokens_details"].(map[string]any); !ok || d["cached_tokens"] != float64(80) {
		t.Errorf("cached_tokens 未映射: %#v", usage["input_tokens_details"])
	}
	if d, ok := usage["output_tokens_details"].(map[string]any); !ok || d["reasoning_tokens"] != float64(7) {
		t.Errorf("reasoning_tokens 未映射: %#v", usage["output_tokens_details"])
	}
}

func TestFromChatCompletionTextAndUsage(t *testing.T) {
	resp := map[string]any{
		"id":      "chatcmpl-9",
		"object":  "chat.completion",
		"created": float64(1753600000),
		"model":   "glm-5.2",
		"choices": []any{map[string]any{
			"index":         float64(0),
			"finish_reason": "stop",
			"message": map[string]any{
				"role":              "assistant",
				"content":           "你好",
				"reasoning_content": "思考",
			},
		}},
		"usage": map[string]any{"prompt_tokens": float64(3), "completion_tokens": float64(2), "total_tokens": float64(5)},
	}
	out := throughJSON(t, FromChatCompletion(resp, Meta{Model: "cn:glm-5.2"}))
	if out["id"] != "chatcmpl-9" || out["object"] != "response" || out["status"] != "completed" {
		t.Errorf("头部字段 = %#v", out)
	}
	if out["model"] != "glm-5.2" {
		t.Errorf("model = %v", out["model"])
	}
	if out["created_at"] != float64(1753600000) {
		t.Errorf("created_at = %v", out["created_at"])
	}
	output := out["output"].([]any)
	if len(output) != 2 {
		t.Fatalf("output 应为 reasoning + message: %#v", output)
	}
	if output[0].(map[string]any)["type"] != "reasoning" {
		t.Errorf("output[0] = %#v", output[0])
	}
	msg := output[1].(map[string]any)
	if msg["type"] != "message" || msg["role"] != "assistant" {
		t.Errorf("output[1] = %#v", msg)
	}
	content := msg["content"].([]any)[0].(map[string]any)
	if content["text"] != "你好" {
		t.Errorf("content = %#v", content)
	}
	usage := out["usage"].(map[string]any)
	if usage["input_tokens"] != float64(3) || usage["output_tokens"] != float64(2) || usage["total_tokens"] != float64(5) {
		t.Errorf("usage = %#v", usage)
	}
}

func TestFromChatCompletionToolCalls(t *testing.T) {
	resp := map[string]any{
		"id":      "chatcmpl-9",
		"created": float64(1),
		"model":   "m",
		"choices": []any{map[string]any{
			"finish_reason": "tool_calls",
			"message": map[string]any{
				"role": "assistant",
				"tool_calls": []any{map[string]any{
					"id":   "call_1",
					"type": "function",
					"function": map[string]any{
						"name":      "read_file",
						"arguments": `{"path":"/a"}`,
					},
				}},
			},
		}},
	}
	out := FromChatCompletion(resp, Meta{Model: "m"})
	item := throughJSON(t, FromChatCompletion(resp, Meta{Model: "m"}))["output"].([]any)[0].(map[string]any)
	if item["type"] != "function_call" || item["call_id"] != "call_1" || item["name"] != "read_file" {
		t.Errorf("item = %#v", item)
	}
	if item["arguments"] != `{"path":"/a"}` {
		t.Errorf("arguments = %#v", item["arguments"])
	}
	// tool_calls 但没有 content → 不应伪造空 message 项。
	for _, raw := range out["output"].([]any) {
		if raw.(map[string]any)["type"] == "message" {
			t.Errorf("无正文时不应出现 message 项: %#v", raw)
		}
	}
}

func TestFromChatCompletionToolCallWithoutIDGetsSynthetic(t *testing.T) {
	resp := map[string]any{
		"id":      "chatcmpl-9",
		"created": float64(1),
		"model":   "m",
		"choices": []any{map[string]any{
			"finish_reason": "tool_calls",
			"message": map[string]any{
				"tool_calls": []any{map[string]any{
					"type":     "function",
					"function": map[string]any{"name": "a", "arguments": "{}"},
				}},
			},
		}},
	}
	item := throughJSON(t, FromChatCompletion(resp, Meta{Model: "m"}))["output"].([]any)[0].(map[string]any)
	if item["call_id"] != "chatcmpl-9_call_0" || item["id"] != "chatcmpl-9_call_0" {
		t.Errorf("缺 call id 时应生成合成 id: %#v", item)
	}
}

func TestFromChatCompletionMissingFieldsFallback(t *testing.T) {
	// 聚合结果缺 id/created/model、无 choices 时不应 panic，且要有可解释的兜底。
	out := throughJSON(t, FromChatCompletion(map[string]any{}, Meta{Model: "cn:x"}))
	if str(out["id"]) == "" {
		t.Error("id 兜底为空")
	}
	if out["model"] != "cn:x" {
		t.Errorf("model 兜底 = %v", out["model"])
	}
	if out["status"] != "completed" {
		t.Errorf("status = %v", out["status"])
	}
	if n := len(out["output"].([]any)); n != 0 {
		t.Errorf("无 choices 时 output 应为空数组: %#v", out["output"])
	}
	if out["usage"] != nil {
		t.Errorf("无 usage 时应为 null: %#v", out["usage"])
	}
}

func TestFromChatCompletionLengthIncomplete(t *testing.T) {
	resp := map[string]any{
		"id": "c", "created": float64(1), "model": "m",
		"choices": []any{map[string]any{
			"finish_reason": "length",
			"message":       map[string]any{"content": "x"},
		}},
	}
	out := throughJSON(t, FromChatCompletion(resp, Meta{Model: "m"}))
	if out["status"] != "incomplete" {
		t.Errorf("status = %v", out["status"])
	}
	det := out["incomplete_details"].(map[string]any)
	if det["reason"] != "max_output_tokens" {
		t.Errorf("reason = %v", det["reason"])
	}
	// 输出项的 status 也应反映 incomplete（与 status 字段保持一致）。
	if s := out["output"].([]any)[0].(map[string]any)["status"]; s != "incomplete" {
		t.Errorf("item status = %v", s)
	}
}

func TestFromChatCompletionContentPartsText(t *testing.T) {
	// 上游偶发返回 parts 数组形态的 content：需拼接出文本。
	resp := map[string]any{
		"id": "c", "created": float64(1), "model": "m",
		"choices": []any{map[string]any{
			"finish_reason": "stop",
			"message": map[string]any{
				"content": []any{
					map[string]any{"type": "text", "text": "a"},
					map[string]any{"type": "text", "text": "b"},
				},
			},
		}},
	}
	item := throughJSON(t, FromChatCompletion(resp, Meta{Model: "m"}))["output"].([]any)[0].(map[string]any)
	content := item["content"].([]any)[0].(map[string]any)
	if content["text"] != "ab" {
		t.Errorf("text = %v", content["text"])
	}
}

func TestUsageObjectHandlesSplitCacheFields(t *testing.T) {
	// prompt_tokens 缺失但 cache hit/miss 并存时按两者之和兜底。
	s := &streamState{usage: map[string]any{
		"prompt_cache_hit_tokens":  float64(80),
		"prompt_cache_miss_tokens": float64(20),
		"completion_tokens":        float64(5),
	}}
	u := throughJSON(t, s.usageObject())
	if u["input_tokens"] != float64(100) {
		t.Errorf("input_tokens = %v", u["input_tokens"])
	}
	if u["total_tokens"] != float64(105) {
		t.Errorf("total_tokens 未按 input+output 兜底: %v", u["total_tokens"])
	}
}

func TestStreamStateResponseIDStableAcrossEnvelope(t *testing.T) {
	// 上游完全无 id 时，created 与 completed 必须用同一个本地生成 id。
	sse := chatSSE(`{"model":"m","choices":[{"index":0,"delta":{"content":"x"}}]}`)
	_, payloads := runStream(t, Meta{Model: "m"}, sse)
	created := firstEventOf(t, payloads, eventCreated)["response"].(map[string]any)
	completed := firstEventOf(t, payloads, eventCompleted)["response"].(map[string]any)
	if created["id"] != completed["id"] || str(created["id"]) == "" {
		t.Errorf("id 不一致: created=%v completed=%v", created["id"], completed["id"])
	}
	if !strings.HasPrefix(str(created["id"]), "resp_") {
		t.Errorf("本地兜底 id 应以 resp_ 开头: %v", created["id"])
	}
}

func TestWriteStreamForwardsCommentKeepalive(t *testing.T) {
	// 上游 ": heartbeat" 注释行必须原样转发：长思考/长参数生成期间它是唯一的
	// 保活信号，丢弃会让客户端流空闲超时。
	sse := ": heartbeat\ndata: " + deltaFrame(map[string]any{"content": "x"}) + "\n\n: heartbeat\ndata: [DONE]\n\n"
	rec := httptest.NewRecorder()
	if err := WriteStream(rec, strings.NewReader(sse), Meta{Model: "m"}); err != nil {
		t.Fatalf("WriteStream: %v", err)
	}
	body := rec.Body.String()
	if strings.Count(body, ": heartbeat") != 2 {
		t.Errorf("保活注释未原样转发（期望 2 次）: %q", body)
	}
	// 注释不得被当成数据帧解析。
	if strings.Contains(body, "data: : heartbeat") {
		t.Error("注释被错误写成 data 帧")
	}
	// 事件与注释共存时事件链仍完整。
	payloads := eventPayloads(t, body)
	if typesOf(payloads)[len(payloads)-1] != eventCompleted {
		t.Errorf("末尾应为 completed: %v", typesOf(payloads))
	}
}

func TestWriteStreamIgnoresNonDataGarbage(t *testing.T) {
	// 非 data 非注释的行（上游偶发噪声）不得让翻译中断，也不得产生事件。
	sse := "event: ping\ndata: " + deltaFrame(map[string]any{"content": "x"}) + "\n\ngarbage line\ndata: [DONE]\n\n"
	rec := httptest.NewRecorder()
	if err := WriteStream(rec, strings.NewReader(sse), Meta{Model: "m"}); err != nil {
		t.Fatalf("WriteStream: %v", err)
	}
	payloads := eventPayloads(t, rec.Body.String())
	if typesOf(payloads)[len(payloads)-1] != eventCompleted {
		t.Errorf("噪声行不应中断翻译: %v", typesOf(payloads))
	}
}

func TestWriteStreamInvalidJSONFrameSkipped(t *testing.T) {
	// 坏 JSON 帧跳过，但有效帧照常翻译（与 upstream.Stream 的宽容语义一致）。
	sse := "data: {not json}\ndata: " + deltaFrame(map[string]any{"content": "ok"}) + "\n\ndata: [DONE]\n\n"
	rec := httptest.NewRecorder()
	if err := WriteStream(rec, strings.NewReader(sse), Meta{Model: "m"}); err != nil {
		t.Fatalf("WriteStream: %v", err)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"delta":"ok"`) {
		t.Errorf("有效帧未翻译: %s", body)
	}
}

func TestFromChatCompletionAcceptsConcreteToolCallSlice(t *testing.T) {
	// 回归：upstream.Aggregate 直接构造 []map[string]any（不是 []any）。
	// 只断言 []any 会让非流式工具调用静默丢失——线上表现为「模型没调工具」。
	resp := map[string]any{
		"id":      "chatcmpl-x",
		"created": float64(1),
		"model":   "m",
		"choices": []any{map[string]any{
			"finish_reason": "tool_calls",
			"message": map[string]any{
				"role":    "assistant",
				"content": "",
				"tool_calls": []map[string]any{
					{
						"id":       "call_a",
						"type":     "function",
						"index":    0,
						"function": map[string]any{"name": "read_file", "arguments": `{"path":"/etc/hostname"}`},
					},
				},
			},
		}},
	}
	output := FromChatCompletion(resp, Meta{Model: "m"})["output"].([]any)
	if len(output) != 1 {
		t.Fatalf("具体类型 tool_calls 必须被接受，output=%#v", output)
	}
	item := output[0].(map[string]any)
	if item["type"] != "function_call" || item["name"] != "read_file" || item["call_id"] != "call_a" {
		t.Errorf("item = %#v", item)
	}
	if item["arguments"] != `{"path":"/etc/hostname"}` {
		t.Errorf("arguments = %#v", item["arguments"])
	}
}

func TestMessageTextAcceptsConcretePartSlice(t *testing.T) {
	// 同理：parts 也可能是 []map[string]any。
	got := messageText([]map[string]any{
		{"type": "text", "text": "a"},
		{"type": "text", "text": "b"},
	})
	if got != "ab" {
		t.Errorf("messageText = %q", got)
	}
}

func TestToolCallItemsIgnoresUnexpectedType(t *testing.T) {
	// 非切片类型（上游偶发畸形）不应 panic，也不应伪造输出项。
	if items := toolCallItems("not-a-slice", "resp_1", "completed"); items != nil {
		t.Errorf("畸形 tool_calls 应返回 nil: %#v", items)
	}
	if items := toolCallItems(nil, "resp_1", "completed"); items != nil {
		t.Errorf("nil tool_calls 应返回 nil: %#v", items)
	}
}
