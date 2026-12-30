package responses

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

// compactReq 解析 compact 转换结果。
func compactReq(t *testing.T, in string) (map[string]any, *CompactState) {
	t.Helper()
	st := &CompactState{}
	out, err := ConvertCompactRequest([]byte(in), st)
	if err != nil {
		t.Fatalf("ConvertCompactRequest(%s) error: %v", in, err)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("转换结果不是 JSON: %v (%s)", err, out)
	}
	return m, st
}

func TestConvertCompactRequestInstructionsAndInput(t *testing.T) {
	m, st := compactReq(t, `{"model":"m","instructions":"compress this","input":[
		{"type":"message","role":"user","content":[{"type":"input_text","text":"do the thing"}]},
		{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}
	]}`)
	if m["model"] != "m" {
		t.Errorf("model=%v", m["model"])
	}
	if m["stream"] != false {
		t.Errorf("compact 必须非流式: stream=%v", m["stream"])
	}
	msgs := msgs(t, m)
	if len(msgs) != 3 {
		t.Fatalf("want 3 messages (system+user+assistant), got %d: %v", len(msgs), msgs)
	}
	if msgs[0]["role"] != "system" || msgs[0]["content"] != "compress this" {
		t.Errorf("instructions 未转 system: %#v", msgs[0])
	}
	if msgs[1]["role"] != "user" || msgs[1]["content"] != "do the thing" {
		t.Errorf("user 消息错误: %#v", msgs[1])
	}
	// 保留的用户消息供 output 使用
	if st.Model != "m" {
		t.Errorf("state.Model=%v", st.Model)
	}
	if len(st.RetainedUserMessages) != 1 {
		t.Fatalf("应保留 1 条用户消息: %#v", st.RetainedUserMessages)
	}
}

func TestConvertCompactRequestDefaultInstructions(t *testing.T) {
	// 官方此字段是「压缩指令」；缺省时必须补内置指令，否则模型不知道要压缩。
	m, _ := compactReq(t, `{"model":"m","input":"hi"}`)
	msgs := msgs(t, m)
	if msgs[0]["role"] != "system" {
		t.Fatalf("缺 instructions 时应补 system 指令: %#v", msgs[0])
	}
	if got := msgs[0]["content"].(string); !strings.Contains(got, "compacting") {
		t.Errorf("默认指令内容不对: %q", got)
	}
}

func TestConvertCompactRequestDropsTools(t *testing.T) {
	// 压缩不应触发工具调用：tools/tool_choice/text 全部丢弃。
	m, _ := compactReq(t, `{"model":"m","input":"hi",
		"tools":[{"type":"function","name":"t","parameters":{"type":"object"}}],
		"tool_choice":"auto",
		"text":{"format":{"type":"json_object"}}}`)
	for _, k := range []string{"tools", "tool_choice", "response_format"} {
		if v, ok := m[k]; ok && v != nil {
			t.Errorf("compact 不应带 %s: %#v", k, v)
		}
	}
}

func TestConvertCompactRequestRejectsStream(t *testing.T) {
	// 官方 compact 是 unary（codex-rs: IsStream()==false）：显式 stream:true 属用法错误。
	_, err := ConvertCompactRequest([]byte(`{"model":"m","input":"hi","stream":true}`), nil)
	if err == nil {
		t.Fatal("stream:true 应报错")
	}
	if !strings.Contains(err.Error(), "unary") {
		t.Errorf("错误信息应说明 unary: %v", err)
	}
	// stream:false 正常
	if _, err := ConvertCompactRequest([]byte(`{"model":"m","input":"hi","stream":false}`), nil); err != nil {
		t.Errorf("stream:false 不应报错: %v", err)
	}
}

func TestConvertCompactRequestErrors(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"空 body", ``, "empty request body"},
		{"非法 JSON", `{`, "invalid JSON body"},
		{"缺 model", `{"input":"hi"}`, "model is required"},
		{"缺 input", `{"model":"m"}`, "input is required"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ConvertCompactRequest([]byte(c.in), nil)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err=%v want contains %q", err, c.want)
			}
		})
	}
}

func TestConvertCompactRequestPassthroughServiceTierAndCacheKey(t *testing.T) {
	m, _ := compactReq(t, `{"model":"m","input":"hi","service_tier":"default","prompt_cache_key":"k1"}`)
	if m["service_tier"] != "default" {
		t.Errorf("service_tier=%v", m["service_tier"])
	}
	if m["prompt_cache_key"] != "k1" {
		t.Errorf("prompt_cache_key 应透传（长输入命中前缀缓存可显著降本）: %v", m["prompt_cache_key"])
	}
}

func TestRetainedUserMessages(t *testing.T) {
	// 数组：只挑 role=user（显式 type=message 或省略 type）
	out := retainedUserMessages(json.RawMessage(`[
		{"type":"message","role":"user","content":"a"},
		{"type":"message","role":"assistant","content":"b"},
		{"role":"user","content":"c"},
		{"type":"function_call","call_id":"x","name":"f","arguments":"{}"},
		{"type":"function_call_output","call_id":"x","output":"r"}
	]`))
	if len(out) != 2 {
		t.Fatalf("应保留 2 条用户消息: %#v", out)
	}
	// 字符串 input → 等价一条用户消息
	out = retainedUserMessages(json.RawMessage(`"hello"`))
	if len(out) != 1 {
		t.Fatalf("字符串 input 应转为 1 条用户消息: %#v", out)
	}
	if out[0].(map[string]any)["role"] != "user" {
		t.Errorf("role=%v", out[0])
	}
	// 缺省/畸形 → nil，不 panic
	if got := retainedUserMessages(nil); got != nil {
		t.Errorf("nil input → nil: %#v", got)
	}
	if got := retainedUserMessages(json.RawMessage(`{bad json`)); got != nil {
		t.Errorf("坏 JSON → nil: %#v", got)
	}
}

func TestBuildCompactResponseShape(t *testing.T) {
	st := &CompactState{Model: "m", RetainedUserMessages: []any{
		map[string]any{"type": "message", "role": "user", "content": "first"},
		map[string]any{"type": "message", "role": "user", "content": "second"},
	}}
	usage := map[string]any{"prompt_tokens": float64(100), "completion_tokens": float64(20), "total_tokens": float64(120)}
	out := throughJSON(t, BuildCompactResponse("the summary", usage, st))

	if out["object"] != "response.compaction" {
		t.Errorf("object=%v", out["object"])
	}
	if id, _ := out["id"].(string); !strings.HasPrefix(id, "resp_") {
		t.Errorf("响应 id 应以 resp_ 开头: %v", out["id"])
	}
	if out["created_at"] == nil {
		t.Error("created_at 缺失")
	}
	output, ok := out["output"].([]any)
	if !ok || len(output) != 3 {
		t.Fatalf("output 应为 2 条用户消息 + 1 个压缩项: %#v", out["output"])
	}
	// 前两条是保留的用户消息，最后一条是压缩项（官方语义）
	if output[0].(map[string]any)["role"] != "user" || output[1].(map[string]any)["role"] != "user" {
		t.Errorf("前两条应是用户消息: %#v", output[:2])
	}
	item := output[2].(map[string]any)
	if item["type"] != "compaction" {
		t.Fatalf("最后一项应是 compaction: %#v", item)
	}
	if id, _ := item["id"].(string); !strings.HasPrefix(id, "cmp_") {
		t.Errorf("压缩项 id 应以 cmp_ 开头: %v", item["id"])
	}
	// usage 按 Responses 口径映射
	u := out["usage"].(map[string]any)
	if u["input_tokens"] != float64(100) || u["output_tokens"] != float64(20) || u["total_tokens"] != float64(120) {
		t.Errorf("usage=%#v", u)
	}
}

func TestBuildCompactResponseWithoutRetainedMessages(t *testing.T) {
	// 客户端只发了 assistant/工具项：output 仍须含且仅含压缩项（不能空）。
	out := throughJSON(t, BuildCompactResponse("s", nil, &CompactState{}))
	output := out["output"].([]any)
	if len(output) != 1 || output[0].(map[string]any)["type"] != "compaction" {
		t.Fatalf("output 应只有压缩项: %#v", output)
	}
	if out["usage"] != nil {
		t.Errorf("无 usage 时 JSON 应为 null: %#v", out["usage"])
	}
}

func TestBuildCompactResponseDistinctIDs(t *testing.T) {
	// 同毫秒内两次压缩不能撞 id（客户端按 id 引用）。
	a := BuildCompactResponse("s", nil, nil)
	b := BuildCompactResponse("s", nil, nil)
	if a["id"] == b["id"] {
		t.Errorf("两次压缩响应 id 相同: %v", a["id"])
	}
	ia := a["output"].([]any)[0].(map[string]any)["id"]
	ib := b["output"].([]any)[0].(map[string]any)["id"]
	if ia == ib {
		t.Errorf("两次压缩项 id 相同: %v", ia)
	}
}

func TestCompactionPayloadRoundTrip(t *testing.T) {
	summary := "目标：修复登录；已完成：改完 handler；未完成：补测试。"
	enc := encodeCompactionPayload(summary)
	if enc == "" {
		t.Fatal("编码为空")
	}
	got, ok := DecodeCompactionPayload(enc)
	if !ok || got != summary {
		t.Fatalf("round trip 失败: ok=%v got=%q", ok, got)
	}
	// 明文不得出现在载荷里（避免被当普通文本误读）
	if strings.Contains(enc, "登录") {
		t.Error("载荷不应包含明文摘要")
	}
}

func TestDecodeCompactionPayloadRejectsForeign(t *testing.T) {
	// 真 OpenAI 密文 / 垃圾串 → ok=false，调用方走降级分支而不是报错。
	for _, s := range []string{"", "   ", "gAAAAABm-not-our-payload", "!!!not-base64!!!", "eyJmb28iOiJiYXIifQ"} {
		if _, ok := DecodeCompactionPayload(s); ok {
			t.Errorf("%q 不应被识别为本网关载荷", s)
		}
	}
}

func TestCompactionPayloadVersionMismatch(t *testing.T) {
	// 版本不符 → 拒绝（未来格式变更时不误读旧载荷）。
	raw := `{"wb2a_compaction":"wb2a_compaction","v":999,"summary":"x"}`
	enc := base64RawURL(raw)
	if _, ok := DecodeCompactionPayload(enc); ok {
		t.Error("版本不符应被拒绝")
	}
	// tag 不符 → 拒绝
	raw = `{"wb2a_compaction":"other","v":1,"summary":"x"}`
	if _, ok := DecodeCompactionPayload(base64RawURL(raw)); ok {
		t.Error("tag 不符应被拒绝")
	}
}

func TestAssistantTextPicksContentNotReasoning(t *testing.T) {
	resp := map[string]any{
		"choices": []any{map[string]any{
			"message": map[string]any{
				"role":              "assistant",
				"content":           "  the summary  ",
				"reasoning_content": "internal thinking",
			},
		}},
	}
	if got := AssistantText(resp); got != "the summary" {
		t.Errorf("AssistantText=%q（应取 content 并 trim，不含 reasoning）", got)
	}
	// 畸形输入不 panic
	for _, bad := range []map[string]any{{}, {"choices": []any{}}, {"choices": "x"}} {
		if got := AssistantText(bad); got != "" {
			t.Errorf("畸形输入应返回空串: %#v -> %q", bad, got)
		}
	}
}

func TestAssistantTextHandlesContentParts(t *testing.T) {
	// 上游偶发 parts 形态 content：需拼接。
	resp := map[string]any{
		"choices": []any{map[string]any{
			"message": map[string]any{
				"content": []any{
					map[string]any{"type": "text", "text": "a"},
					map[string]any{"type": "text", "text": "b"},
				},
			},
		}},
	}
	if got := AssistantText(resp); got != "ab" {
		t.Errorf("parts content 拼接失败: %q", got)
	}
}

// TestCompactionItemRoundTripThroughResponses 是本设计的核心闭环测试：
// compact 产出的压缩项，被客户端原样当作下一轮 /v1/responses 的 input 回传时，
// 必须还原成一条上下文消息（否则压缩后的历史全丢，模型什么都看不到）。
func TestCompactionItemRoundTripThroughResponses(t *testing.T) {
	const summary = "之前已完成 A 和 B，当前在做 C。"
	st := &CompactState{RetainedUserMessages: []any{
		map[string]any{"type": "message", "role": "user", "content": "最初的请求"},
	}}
	compacted := BuildCompactResponse(summary, nil, st)
	output := compacted["output"].([]any)

	// 客户端把 output 原样作为下一轮 input（再追加一条新用户消息）
	nextInput := append([]any{}, output...)
	nextInput = append(nextInput, map[string]any{
		"type": "message", "role": "user", "content": "继续做 C",
	})
	body, _ := json.Marshal(map[string]any{"model": "m", "input": nextInput})

	m := chatReq(t, string(body))
	msgs := msgs(t, m)
	if len(msgs) != 3 {
		t.Fatalf("应还原出 3 条消息（保留的用户消息 + 摘要 + 新消息），实际 %d: %v", len(msgs), msgs)
	}
	if msgs[0]["content"] != "最初的请求" {
		t.Errorf("保留的用户消息丢失: %#v", msgs[0])
	}
	summaryMsg, _ := msgs[1]["content"].(string)
	if !strings.Contains(summaryMsg, summary) {
		t.Errorf("摘要未还原到上下文: %q", summaryMsg)
	}
	if !strings.Contains(summaryMsg, "summary") {
		t.Errorf("摘要消息应带醒目前缀: %q", summaryMsg)
	}
	if msgs[2]["content"] != "继续做 C" {
		t.Errorf("新消息应在其后: %#v", msgs[2])
	}
}

func TestForeignCompactionItemIsIgnored(t *testing.T) {
	// 非本网关的压缩项（真 OpenAI 密文）：忽略而不是报错，其余消息照常。
	m := chatReq(t, `{"model":"m","input":[
		{"type":"compaction","id":"cmp_1","encrypted_content":"gAAAAABreal-openai-blob"},
		{"type":"message","role":"user","content":"hi"}
	]}`)
	got := msgs(t, m)
	if len(got) != 1 || got[0]["content"] != "hi" {
		t.Fatalf("外来压缩项应被忽略，其余消息保留: %v", got)
	}
}

// base64RawURL 测试内构造载荷用（与实现同一编码，避免手写 base64）。
func base64RawURL(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}
