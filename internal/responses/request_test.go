package responses

import (
	"encoding/json"
	"strings"
	"testing"
)

// chatReq 解析转换结果便于断言。
func chatReq(t *testing.T, in string) map[string]any {
	t.Helper()
	out, err := ConvertRequest([]byte(in))
	if err != nil {
		t.Fatalf("ConvertRequest(%s) error: %v", in, err)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("converted body not JSON: %v (%s)", err, out)
	}
	return m
}

func msgs(t *testing.T, m map[string]any) []map[string]any {
	t.Helper()
	raw, ok := m["messages"].([]any)
	if !ok {
		t.Fatalf("messages missing/not array: %v", m["messages"])
	}
	out := make([]map[string]any, 0, len(raw))
	for _, r := range raw {
		mm, ok := r.(map[string]any)
		if !ok {
			t.Fatalf("message not object: %v", r)
		}
		out = append(out, mm)
	}
	return out
}

func TestConvertRequestInstructionsAndStringInput(t *testing.T) {
	m := chatReq(t, `{"model":"m","instructions":"be terse","input":"hi"}`)
	got := msgs(t, m)
	if len(got) != 2 {
		t.Fatalf("want 2 messages, got %d: %v", len(got), got)
	}
	if got[0]["role"] != "system" || got[0]["content"] != "be terse" {
		t.Errorf("system msg = %v", got[0])
	}
	if got[1]["role"] != "user" || got[1]["content"] != "hi" {
		t.Errorf("user msg = %v", got[1])
	}
	if m["model"] != "m" {
		t.Errorf("model = %v", m["model"])
	}
}

func TestConvertRequestInstructionsEmptySkipped(t *testing.T) {
	m := chatReq(t, `{"model":"m","instructions":"   ","input":"hi"}`)
	if got := msgs(t, m); len(got) != 1 {
		t.Fatalf("blank instructions must not create system msg: %v", got)
	}
}

func TestConvertRequestInputArrayMessageItems(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":[
		{"type":"message","role":"user","content":[{"type":"input_text","text":"hello "},{"type":"input_text","text":"world"}]},
		{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi there"}]},
		{"role":"user","content":"plain"}
	]}`)
	got := msgs(t, m)
	if len(got) != 3 {
		t.Fatalf("want 3 messages, got %d: %v", len(got), got)
	}
	// 纯文本 parts 收敛为字符串
	if got[0]["content"] != "hello world" {
		t.Errorf("text-only parts must collapse to string, got %#v", got[0]["content"])
	}
	if got[1]["role"] != "assistant" || got[1]["content"] != "hi there" {
		t.Errorf("assistant msg = %v", got[1])
	}
	if got[2]["role"] != "user" || got[2]["content"] != "plain" {
		t.Errorf("role 省略时应按 user 处理: %v", got[2])
	}
}

func TestConvertRequestFunctionCallBecomesAssistantToolCalls(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":[
		{"type":"message","role":"user","content":"read file"},
		{"type":"function_call","call_id":"call_1","name":"read_file","arguments":"{\"path\":\"/a\"}"},
		{"type":"function_call_output","call_id":"call_1","output":"file body"}
	]}`)
	got := msgs(t, m)
	if len(got) != 3 {
		t.Fatalf("want 3 messages (user, assistant+tool_call, tool), got %d: %v", len(got), got)
	}
	asst := got[1]
	if asst["role"] != "assistant" {
		t.Fatalf("function_call 必须挂到 assistant: %v", asst)
	}
	tcs, ok := asst["tool_calls"].([]any)
	if !ok || len(tcs) != 1 {
		t.Fatalf("tool_calls = %#v", asst["tool_calls"])
	}
	tc := tcs[0].(map[string]any)
	if tc["id"] != "call_1" || tc["type"] != "function" {
		t.Errorf("tool_call = %v", tc)
	}
	fn := tc["function"].(map[string]any)
	if fn["name"] != "read_file" || fn["arguments"] != `{"path":"/a"}` {
		t.Errorf("function = %v", fn)
	}
	tool := got[2]
	if tool["role"] != "tool" || tool["tool_call_id"] != "call_1" || tool["content"] != "file body" {
		t.Errorf("tool msg = %v", tool)
	}
}

func TestConvertRequestMultipleFunctionCallsShareAssistant(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":[
		{"type":"function_call","call_id":"c1","name":"a","arguments":"{}"},
		{"type":"function_call","call_id":"c2","name":"b","arguments":"{}"}
	]}`)
	got := msgs(t, m)
	if len(got) != 1 {
		t.Fatalf("两次连续 function_call 应共享同一条 assistant: %v", got)
	}
	if n := len(got[0]["tool_calls"].([]any)); n != 2 {
		t.Fatalf("tool_calls 数 = %d", n)
	}
}

func TestConvertRequestFunctionCallArgumentsObjectSerialized(t *testing.T) {
	// 上游要求 arguments 是 JSON 字符串；对象形态必须序列化而不是原样塞入。
	m := chatReq(t, `{"model":"m","input":[{"type":"function_call","call_id":"c1","name":"a","arguments":{"path":"/x"}}]}`)
	got := msgs(t, m)
	fn := got[0]["tool_calls"].([]any)[0].(map[string]any)["function"].(map[string]any)
	if fn["arguments"] != `{"path":"/x"}` {
		t.Errorf("arguments = %#v", fn["arguments"])
	}
}

func TestConvertRequestFunctionCallOutputObjectStringified(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":[{"type":"function_call_output","call_id":"c1","output":{"ok":true}}]}`)
	got := msgs(t, m)
	if got[0]["content"] != `{"ok":true}` {
		t.Errorf("非字符串 output 应序列化为字符串: %#v", got[0]["content"])
	}
}

func TestConvertRequestReasoningItemIsDropped(t *testing.T) {
	// Codex 回传历史时会带 type=reasoning 的输出项：无 chat 等价物，跳过而不是报错。
	m := chatReq(t, `{"model":"m","input":[
		{"type":"reasoning","id":"r1","summary":[{"type":"summary_text","text":"thinking"}]},
		{"type":"message","role":"user","content":"hi"}
	]}`)
	got := msgs(t, m)
	if len(got) != 1 || got[0]["content"] != "hi" {
		t.Fatalf("reasoning item 应被跳过: %v", got)
	}
}

func TestConvertRequestToolsFlatToNested(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":"hi","tools":[
		{"type":"function","name":"read_file","description":"read","parameters":{"type":"object","properties":{"path":{"type":"string"}}}},
		{"type":"web_search"}
	]}`)
	tools, ok := m["tools"].([]any)
	if !ok || len(tools) != 1 {
		t.Fatalf("非 function 工具应被丢弃，仅留 1 个: %#v", m["tools"])
	}
	tool := tools[0].(map[string]any)
	if tool["type"] != "function" {
		t.Errorf("type = %v", tool["type"])
	}
	fn := tool["function"].(map[string]any)
	if fn["name"] != "read_file" || fn["description"] != "read" {
		t.Errorf("function = %v", fn)
	}
	if params, ok := fn["parameters"].(map[string]any); !ok || params["type"] != "object" {
		t.Errorf("parameters = %#v", fn["parameters"])
	}
}

func TestConvertRequestToolWithoutParametersGetsEmptySchema(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":"hi","tools":[{"type":"function","name":"ping"}]}`)
	fn := m["tools"].([]any)[0].(map[string]any)["function"].(map[string]any)
	params, ok := fn["parameters"].(map[string]any)
	if !ok || params["type"] != "object" {
		t.Fatalf("缺 parameters 时必须补空 schema（上游对 nil 会 400）: %#v", fn["parameters"])
	}
}

func TestConvertRequestToolChoiceStringAndObject(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":"hi","tool_choice":"auto"}`)
	if m["tool_choice"] != "auto" {
		t.Errorf("tool_choice = %#v", m["tool_choice"])
	}
	m = chatReq(t, `{"model":"m","input":"hi","tool_choice":{"type":"function","name":"read_file"}}`)
	tc, ok := m["tool_choice"].(map[string]any)
	if !ok {
		t.Fatalf("tool_choice 对象形态错误: %#v", m["tool_choice"])
	}
	fn, ok := tc["function"].(map[string]any)
	if !ok || fn["name"] != "read_file" || tc["type"] != "function" {
		t.Errorf("嵌套形态错误: %#v", tc)
	}
}

func TestConvertRequestMaxOutputTokensMapsToMaxTokens(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":"hi","max_output_tokens":1234}`)
	if v, ok := m["max_tokens"].(float64); !ok || int(v) != 1234 {
		t.Errorf("max_tokens = %#v", m["max_tokens"])
	}
	if _, exists := m["max_output_tokens"]; exists {
		t.Error("max_output_tokens 不应透传给上游")
	}
}

func TestConvertRequestZeroOrNullMaxOutputTokensOmitted(t *testing.T) {
	// 0/null 语义是「未设置」→ 不下发，避免上游把 0 当硬上限直接截断。
	for _, in := range []string{
		`{"model":"m","input":"hi","max_output_tokens":0}`,
		`{"model":"m","input":"hi","max_output_tokens":null}`,
	} {
		m := chatReq(t, in)
		if _, exists := m["max_tokens"]; exists {
			t.Errorf("%s: max_tokens 不应存在 (%#v)", in, m["max_tokens"])
		}
	}
}

func TestConvertRequestReasoningEffort(t *testing.T) {
	cases := map[string]string{
		`{"model":"m","input":"hi","reasoning":{"effort":"high"}}`:    "high",
		`{"model":"m","input":"hi","reasoning":{"effort":"minimal"}}`: "minimal",
		// Responses 的 none ↔ 上游档位表用的 off
		`{"model":"m","input":"hi","reasoning":{"effort":"none"}}`:  "off",
		`{"model":"m","input":"hi","reasoning":{"summary":"auto"}}`: "",
		`{"model":"m","input":"hi"}`:                                "",
	}
	for in, want := range cases {
		m := chatReq(t, in)
		got, _ := m["reasoning_effort"].(string)
		if got != want {
			t.Errorf("%s: reasoning_effort=%q want %q", in, got, want)
		}
	}
}

func TestConvertRequestTextFormat(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":"hi","text":{"format":{"type":"json_object"}}}`)
	rf, ok := m["response_format"].(map[string]any)
	if !ok || rf["type"] != "json_object" {
		t.Fatalf("response_format = %#v", m["response_format"])
	}

	m = chatReq(t, `{"model":"m","input":"hi","text":{"format":{"type":"json_schema","name":"out","schema":{"type":"object"},"strict":true}}}`)
	rf = m["response_format"].(map[string]any)
	if rf["type"] != "json_schema" {
		t.Fatalf("type = %v", rf["type"])
	}
	inner, ok := rf["json_schema"].(map[string]any)
	if !ok || inner["name"] != "out" || inner["strict"] != true {
		t.Fatalf("json_schema 内层 = %#v", rf["json_schema"])
	}
}

func TestConvertRequestPassthroughFields(t *testing.T) {
	m := chatReq(t, `{"model":"m","input":"hi","stream":true,"temperature":0.3,"top_p":0.9,
		"parallel_tool_calls":false,"prompt_cache_key":"k1","user":"u","service_tier":"default"}`)
	if m["stream"] != true {
		t.Errorf("stream = %v", m["stream"])
	}
	if m["temperature"] != 0.3 || m["top_p"] != 0.9 {
		t.Errorf("sampling = %v / %v", m["temperature"], m["top_p"])
	}
	if m["parallel_tool_calls"] != false {
		t.Errorf("parallel_tool_calls = %v", m["parallel_tool_calls"])
	}
	if m["prompt_cache_key"] != "k1" {
		t.Errorf("prompt_cache_key 必须透传（上游前缀缓存费用优化）: %v", m["prompt_cache_key"])
	}
	if m["user"] != "u" || m["service_tier"] != "default" {
		t.Errorf("user/service_tier = %v / %v", m["user"], m["service_tier"])
	}
}

func TestConvertRequestErrors(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"空 body", ``, "empty request body"},
		{"非法 JSON", `{`, "invalid JSON body"},
		{"缺 model", `{"input":"hi"}`, "model is required"},
		{"无 input", `{"model":"m"}`, "input is required"},
		{"仅 instructions 无 input", `{"model":"m","instructions":"x"}`, "input is required"},
		{"previous_response_id 无 input", `{"model":"m","previous_response_id":"resp_1"}`, "previous_response_id is not supported"},
		{"conversation 无 input", `{"model":"m","conversation":"c1"}`, "not supported"},
		{"prompt 无 input", `{"model":"m","prompt":{"id":"p1"}}`, "not supported"},
		{"input 类型不支持", `{"model":"m","input":12}`, "unsupported input type"},
		{"function_call 缺 name", `{"model":"m","input":[{"type":"function_call","call_id":"c"}]}`, "missing name"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ConvertRequest([]byte(c.in))
			if err == nil {
				t.Fatalf("want error containing %q, got nil", c.want)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err=%q want contains %q", err.Error(), c.want)
			}
		})
	}
}

func TestConvertRequestPreviousResponseIDIgnoredWhenInputPresent(t *testing.T) {
	// input 已带全量历史 → previous_response_id 无意义，忽略即可（不报错），
	// 否则 Codex 某些版本回传该字段会整体失败。
	m := chatReq(t, `{"model":"m","input":"hi","previous_response_id":"resp_1"}`)
	if got := msgs(t, m); len(got) != 1 || got[0]["content"] != "hi" {
		t.Fatalf("messages = %v", got)
	}
}
