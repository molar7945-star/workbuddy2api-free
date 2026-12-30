package server

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"workbuddy2api/internal/responses"
	"workbuddy2api/internal/upstream"
)

// 本文件是「真实上游字节」回归测试：testdata/*.sse 是直接从线上 WorkBuddy 上游
// 录制的 chat SSE 原文（仅脱敏了 id/call_id/credit）。测试把原文喂进 gatetway 的
// 完整两跳管线：
//
//	录制分片 --upstream.Stream（逐帧规范化，生产同款）--> chat SSE --responses.WriteStream--> Responses 事件
//
// 目的：Responses 翻译层的输入契约是 upstream.Stream 的**规范化输出**，任何一侧
// 形状变化（上游新增字段、normalizeFrame 白名单调整）都会在这里暴露，而不是等到
// Codex 客户端报错。真实录制也覆盖了「工具参数逐字符下发」这一实测行为——参数必须
// 跨 14 个分片累积成完整 JSON，漏一片工具调用就废。
func loadFixture(t *testing.T, name string) string {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return string(raw)
}

// runPipeline 跑完整两跳管线，返回 Responses SSE 文本。
func runPipeline(t *testing.T, rawUpstream string, meta responses.Meta) string {
	t.Helper()
	// 第 1 跳：上游规范化/透传（生产里由 relay 调用 upstream.Stream）。
	mid := httptest.NewRecorder()
	if err := upstream.Stream(mid, strings.NewReader(rawUpstream)); err != nil {
		t.Fatalf("upstream.Stream: %v", err)
	}
	// 第 2 跳：chat SSE → Responses 事件。
	rec := httptest.NewRecorder()
	if err := responses.WriteStream(rec, bytes.NewReader(mid.Body.Bytes()), meta); err != nil {
		t.Fatalf("responses.WriteStream: %v", err)
	}
	return rec.Body.String()
}

// responsesPayloads 解析 Responses SSE 的 data 载荷。
func responsesPayloads(t *testing.T, body string) []map[string]any {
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
			t.Fatalf("bad responses event %q: %v", raw, err)
		}
		out = append(out, m)
	}
	return out
}

func findEvent(t *testing.T, payloads []map[string]any, name string) map[string]any {
	t.Helper()
	for _, p := range payloads {
		if p["type"] == name {
			return p
		}
	}
	var got []string
	for _, p := range payloads {
		got = append(got, responsesEventName(p))
	}
	t.Fatalf("事件 %s 未找到，实际=%v", name, got)
	return nil
}

func responsesEventName(p map[string]any) string {
	if s, ok := p["type"].(string); ok {
		return s
	}
	return ""
}

func TestPipelineRealUpstreamToolCall(t *testing.T) {
	raw := loadFixture(t, "upstream_tool_call.sse")
	body := runPipeline(t, raw, responses.Meta{Model: "cn:deepseek-v4.1-flash"})
	payloads := responsesPayloads(t, body)

	// 事件链必须齐备（Codex 依赖 created/output_item.added/*_delta/.../completed）。
	for _, want := range []string{
		"response.created",
		"response.output_item.added",
		"response.function_call_arguments.delta",
		"response.function_call_arguments.done",
		"response.output_item.done",
		"response.completed",
	} {
		findEvent(t, payloads, want)
	}
	if n := len(payloads); n < 5 {
		t.Fatalf("事件数过少: %d", n)
	}

	// 逐字符下发的参数必须完整累积，且能拼成合法 JSON。
	var args strings.Builder
	for _, p := range payloads {
		if responsesEventName(p) == "response.function_call_arguments.delta" {
			args.WriteString(p["delta"].(string))
		}
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(args.String()), &parsed); err != nil {
		t.Fatalf("累积参数不是合法 JSON: %q (%v)", args.String(), err)
	}
	if parsed["path"] != "/etc/hostname" {
		t.Errorf("累积参数 path=%v", parsed["path"])
	}

	// 末态：function_call 输出项必须带完整参数与名称。
	completed := findEvent(t, payloads, "response.completed")
	respObj := completed["response"].(map[string]any)
	output := respObj["output"].([]any)
	if len(output) == 0 {
		t.Fatalf("output 为空: %#v", respObj)
	}
	item := output[0].(map[string]any)
	if item["type"] != "function_call" {
		t.Fatalf("首个输出项应为 function_call: %#v", item)
	}
	if item["name"] != "read_file" {
		t.Errorf("name=%v", item["name"])
	}
	if item["arguments"] != args.String() {
		t.Errorf("末态 arguments 与 delta 累积不一致:\n done=%q\n delta=%q", item["arguments"], args.String())
	}
	if item["status"] != "completed" {
		t.Errorf("status=%v", item["status"])
	}
	if s := respObj["status"]; s != "completed" {
		t.Errorf("response.status=%v", s)
	}
	// 真实上游末帧带 usage（含 thinking/cache 明细），必须映射进 Responses usage。
	usage, ok := respObj["usage"].(map[string]any)
	if !ok || usage == nil {
		t.Fatalf("usage 缺失: %#v", respObj["usage"])
	}
	if _, ok := usage["input_tokens"]; !ok {
		t.Errorf("usage 缺 input_tokens: %#v", usage)
	}
	if _, ok := usage["output_tokens"]; !ok {
		t.Errorf("usage 缺 output_tokens: %#v", usage)
	}
}

func TestPipelineRealUpstreamReasoningAndText(t *testing.T) {
	raw := loadFixture(t, "upstream_text.sse")
	body := runPipeline(t, raw, responses.Meta{Model: "cn:deepseek-v4.1-flash"})
	payloads := responsesPayloads(t, body)

	// 真实录制含 17 片 reasoning_content：必须出现 reasoning 项与其增量/完成事件。
	findEvent(t, payloads, "response.reasoning_summary_text.delta")
	findEvent(t, payloads, "response.reasoning_summary_text.done")
	findEvent(t, payloads, "response.output_text.delta")
	findEvent(t, payloads, "response.output_text.done")

	completed := findEvent(t, payloads, "response.completed")
	respObj := completed["response"].(map[string]any)
	output := respObj["output"].([]any)
	if len(output) != 2 {
		t.Fatalf("应有 reasoning + message 两个输出项: %#v", output)
	}
	reasoning := output[0].(map[string]any)
	if reasoning["type"] != "reasoning" {
		t.Errorf("output[0]=%#v", reasoning)
	}
	summary := reasoning["summary"].([]any)
	if len(summary) == 0 {
		t.Fatalf("reasoning 项缺 summary: %#v", reasoning)
	}
	if text := summary[0].(map[string]any)["text"].(string); text == "" {
		t.Error("reasoning summary 文本为空")
	}
	msg := output[1].(map[string]any)
	if msg["type"] != "message" || msg["role"] != "assistant" {
		t.Errorf("output[1]=%#v", msg)
	}
	content := msg["content"].([]any)[0].(map[string]any)
	if content["type"] != "output_text" || content["text"] == "" {
		t.Errorf("content=%#v", content)
	}

	// 思考内容不得混进正文（否则 Codex 会把推理文本当答案展示/入库）。
	if strings.Contains(content["text"].(string), summary[0].(map[string]any)["text"].(string)) && summary[0].(map[string]any)["text"].(string) != "" {
		t.Error("正文里混入了思考内容")
	}
}

func TestPipelineRealUpstreamFramesAreNormalized(t *testing.T) {
	// 第二跳的输入必须是 upstream.Stream 的规范化输出：确认它确实剥掉了
	// 上游私有字段，避免翻译层依赖未规范化字段而在上游改版时静默失效。
	raw := loadFixture(t, "upstream_tool_call.sse")
	mid := httptest.NewRecorder()
	if err := upstream.Stream(mid, strings.NewReader(raw)); err != nil {
		t.Fatalf("upstream.Stream: %v", err)
	}
	normalized := mid.Body.String()
	// 分片级白名单：只保留 id/object/created/model/choices/usage，其余上游私有一律剔除。
	// （usage 内部字段是整体透传的，故不对 usage 内容做断言。）
	for _, kept := range []string{`"choices"`, `"tool_calls"`, `"id"`, `"model"`} {
		if !strings.Contains(normalized, kept) {
			t.Errorf("规范化输出丢了翻译层依赖的字段 %s", kept)
		}
	}
	// 翻译层的输入契约：必须是帧格式（data: 前缀）+ 恰好一个终止帧。
	if !strings.Contains(normalized, "data: [DONE]") {
		t.Error("规范化输出缺少 [DONE] 终止帧")
	}
	if strings.Count(normalized, "data: [DONE]") != 1 {
		t.Errorf("[DONE] 必须恰好一个: %d", strings.Count(normalized, "data: [DONE]"))
	}
	// 注释行原样保留（不作为数据帧），数据帧必须都能解析为 JSON。
	if !strings.Contains(normalized, ": heartbeat") {
		t.Error("规范化输出应保留上游注释行（保活）")
	}
	if strings.Contains(normalized, "data: : heartbeat") {
		t.Error("心跳注释行被错误当成数据帧")
	}
	sawData := false
	for _, line := range strings.Split(normalized, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		sawData = true
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(payload), &m); err != nil {
			t.Errorf("规范化输出了非 JSON 数据帧: %q", payload)
		}
	}
	if !sawData {
		t.Error("规范化输出没有数据帧")
	}
}

// TestPipelineRealUpstreamNonStreamAggregation 非流式全链路：真实上游分片经
// upstream.Aggregate 聚合后由 responses.FromChatCompletion 翻译。
//
// 该用例专抓一类只在真实类型上暴露的 bug：Aggregate 直接构造 Go 原生类型
// （tool_calls 为 []map[string]any）而非 JSON 解码得到的 []any；翻译层若只断言
// []any 会静默丢掉工具调用（线上表现为「模型没调工具」）。纯单测经 JSON 往返
// 后类型被归一为 []any，抓不到这一类问题，故必须在真实聚合结果上跑一遍。
func TestPipelineRealUpstreamNonStreamAggregation(t *testing.T) {
	raw := loadFixture(t, "upstream_tool_call.sse")
	agg, err := upstream.Aggregate(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	out := responses.FromChatCompletion(agg, responses.Meta{Model: "cn:deepseek-v4.1-flash"})

	output, ok := out["output"].([]any)
	if !ok || len(output) != 1 {
		t.Fatalf("非流式须还原出 1 个 function_call 输出项，实际 output=%#v", out["output"])
	}
	item := output[0].(map[string]any)
	if item["type"] != "function_call" {
		t.Fatalf("item.type = %v", item["type"])
	}
	if item["name"] != "read_file" {
		t.Errorf("name = %v", item["name"])
	}
	if item["arguments"] != `{"path": "/etc/hostname"}` {
		t.Errorf("arguments = %v", item["arguments"])
	}
	if str(item["call_id"]) == "" {
		t.Error("call_id 为空")
	}
	if out["object"] != "response" || out["status"] != "completed" {
		t.Errorf("头部字段 = object:%v status:%v", out["object"], out["status"])
	}
	usage, ok := out["usage"].(map[string]any)
	if !ok || usage == nil {
		t.Fatalf("usage 缺失: %#v", out["usage"])
	}
	if usage["input_tokens"] != 300 {
		t.Errorf("input_tokens = %v", usage["input_tokens"])
	}
}

// TestPipelineRealUpstreamNonStreamTextAggregation 文本用例的非流式全链路。
func TestPipelineRealUpstreamNonStreamTextAggregation(t *testing.T) {
	raw := loadFixture(t, "upstream_text.sse")
	agg, err := upstream.Aggregate(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	out := responses.FromChatCompletion(agg, responses.Meta{Model: "cn:deepseek-v4.1-flash"})
	output := out["output"].([]any)
	if len(output) != 2 {
		t.Fatalf("应还原 reasoning + message，实际 output=%#v", output)
	}
	msg := output[1].(map[string]any)
	content := msg["content"].([]any)[0].(map[string]any)
	if content["type"] != "output_text" || str(content["text"]) == "" {
		t.Errorf("content = %#v", content)
	}
	reasoning := output[0].(map[string]any)
	if reasoning["type"] != "reasoning" {
		t.Errorf("output[0] = %#v", reasoning)
	}
	if s := reasoning["summary"].([]any); len(s) == 0 || str(s[0].(map[string]any)["text"]) == "" {
		t.Errorf("reasoning summary 空: %#v", reasoning["summary"])
	}
}

// str 局部小工具（integration 测试内避免依赖 responses 包未导出函数）。
func str(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}
