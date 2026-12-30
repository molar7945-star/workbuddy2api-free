// Package responses 在网关边界实现 OpenAI Responses API（/v1/responses）协议：
// 入站 Responses 请求体转换为上游认的 chat/completions 请求体，出站再把上游的
// chat 分片/聚合结果翻译回 Responses 事件与对象。
//
// 设计取舍：上游（WorkBuddy/CodeBuddy）只有 chat/completions 一种协议，故
// Responses 支持 = 网关侧纯协议翻译，复用既有选号/轮转/成本记账/SSE 透传全链路，
// 不改动 chat 路径任何行为（见 internal/server/responses.go 的接线方式）。
//
// 本文件只负责「请求方向」：Responses → chat。
package responses

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Request 是 Responses API 请求体中网关关心的字段子集。
// 未列出的字段（如 include / truncation / tools 内联类型）按需读取，不做模型化。
type Request struct {
	Model              string          `json:"model"`
	Instructions       json.RawMessage `json:"instructions"`
	Input              json.RawMessage `json:"input"`
	Tools              json.RawMessage `json:"tools"`
	ToolChoice         json.RawMessage `json:"tool_choice"`
	Text               json.RawMessage `json:"text"`
	Reasoning          json.RawMessage `json:"reasoning"`
	MaxOutputTokens    json.RawMessage `json:"max_output_tokens"`
	Temperature        json.RawMessage `json:"temperature"`
	TopP               json.RawMessage `json:"top_p"`
	Stream             json.RawMessage `json:"stream"`
	StreamOptions      json.RawMessage `json:"stream_options"`
	ParallelToolCalls  json.RawMessage `json:"parallel_tool_calls"`
	Metadata           json.RawMessage `json:"metadata"`
	Store              json.RawMessage `json:"store"`
	User               json.RawMessage `json:"user"`
	ServiceTier        json.RawMessage `json:"service_tier"`
	PromptCacheKey     json.RawMessage `json:"prompt_cache_key"`
	PreviousResponseID string          `json:"previous_response_id"`
	// 下列字段在「无状态 chat 上游」语义下无法支持（需要服务端保存会话状态）。
	// 仅在 input 也为空（真正依赖服务端历史）时报错；input 有全量历史时忽略即可。
	Conversation      json.RawMessage `json:"conversation"`
	Prompt            json.RawMessage `json:"prompt"`
	ContextManagement json.RawMessage `json:"context_management"`
}

// compactionSummaryPrefix 把压缩摘要包成一条可被模型理解的上下文消息。
//
// 用 role=user 而不是 role=system：摘要出现在对话中段（压缩项在 input 的位置），
// 中段 system 消息对上游不友好（部分实现对 role 顺序敏感），而 user 侧的自由文本
// 是各模型都能接受的形式；前缀明确标记它是什么，避免模型误当作新指令。
const compactionSummaryPrefix = "[Conversation summary — earlier context was compacted by the gateway]\n"

// input 项类型常量（Responses 协议 input[] 数组元素的 type）。
const (
	inputTypeMessage            = "message"
	inputTypeFunctionCall       = "function_call"
	inputTypeFunctionCallOutput = "function_call_output"
	// inputTypeCompaction：压缩项。客户端把 /v1/responses/compact 返回的 output 原样
	// 当作下一轮 input 回传，其中就含这一项（见 compact.go 的闭环设计）。
	inputTypeCompaction = "compaction"
)

// ConvertRequest 把 Responses 请求体转换为 chat/completions 请求体。
//
// 返回的 body 是直接发往上游的 chat 请求（尚可被 upstream 侧预处理管线改写）。
// err 非 nil 表示客户端请求问题（调用方应回 400）。
func ConvertRequest(in []byte) ([]byte, error) {
	if len(in) == 0 {
		return nil, fmt.Errorf("empty request body")
	}
	var req Request
	if err := json.Unmarshal(in, &req); err != nil {
		return nil, fmt.Errorf("invalid JSON body: %w", err)
	}
	if strings.TrimSpace(req.Model) == "" {
		return nil, fmt.Errorf("model is required")
	}

	// 无状态上游无法处理「依赖服务端历史」的请求。input 为空时才真正无内容可用，
	// 此时 previous_response_id/conversation 无法兑现 → 明确报错而不是静默丢上下文。
	if !hasJSON(req.Input) && req.PreviousResponseID != "" {
		return nil, fmt.Errorf("previous_response_id is not supported by this gateway: resend the full conversation in `input`")
	}
	if !hasJSON(req.Input) && (hasJSON(req.Conversation) || hasJSON(req.Prompt)) {
		return nil, fmt.Errorf("conversation/prompt are not supported by this gateway: resend the full conversation in `input`")
	}

	messages, err := buildMessages(&req)
	if err != nil {
		return nil, err
	}

	out := map[string]any{
		"model":    req.Model,
		"messages": messages,
	}
	if hasJSON(req.Stream) {
		out["stream"] = jsonValue(req.Stream)
	}
	// max_output_tokens → max_tokens（上游只认 max_tokens，见 upstream/payload.go）。
	if v := jsonValue(req.MaxOutputTokens); v != nil {
		if n, ok := positiveNumber(v); ok {
			out["max_tokens"] = n
		}
	}
	for _, f := range []struct {
		dst string
		src json.RawMessage
	}{
		{"temperature", req.Temperature},
		{"top_p", req.TopP},
		{"parallel_tool_calls", req.ParallelToolCalls},
		{"user", req.User},
		{"service_tier", req.ServiceTier},
		{"prompt_cache_key", req.PromptCacheKey},
		{"stream_options", req.StreamOptions},
	} {
		if v := jsonValue(f.src); v != nil {
			out[f.dst] = v
		}
	}

	if tools, err := convertTools(req.Tools); err != nil {
		return nil, err
	} else if tools != nil {
		out["tools"] = tools
	}
	if choice, err := convertToolChoice(req.ToolChoice); err != nil {
		return nil, err
	} else if choice != nil {
		out["tool_choice"] = choice
	}
	if effort := reasoningEffort(req.Reasoning); effort != "" {
		// 上游思维链开关由 upstream/payload.go 依据该字段注入（thinking.go）。
		out["reasoning_effort"] = effort
	}
	if rf := textToResponseFormat(req.Text); rf != nil {
		out["response_format"] = rf
	}

	body, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("marshal chat request: %w", err)
	}
	return body, nil
}

// buildMessages 把 instructions + input 翻译为 chat messages。
// 映射规则对齐 OpenAI 官方 Responses↔Chat 语义：
//   - instructions → 首条 system
//   - input 字符串 → 单条 user
//   - input[] 元素：message（按 role）→ 对应 role 消息；
//     function_call → 追加到上一条 assistant 的 tool_calls；
//     function_call_output → role=tool 消息（tool_call_id = call_id）
func buildMessages(req *Request) ([]map[string]any, error) {
	messages := make([]map[string]any, 0, 4)

	if s, ok := rawString(req.Instructions); ok && strings.TrimSpace(s) != "" {
		messages = append(messages, map[string]any{"role": "system", "content": s})
	}
	if !hasJSON(req.Input) {
		// input 是必填：仅 instructions 没有用户内容，上游会因 messages 缺 user 而 400。
		return nil, fmt.Errorf("input is required")
	}

	switch jsonType(req.Input) {
	case "string":
		s, _ := rawString(req.Input)
		messages = append(messages, map[string]any{"role": "user", "content": s})
		return messages, nil
	case "array":
		var items []map[string]any
		if err := json.Unmarshal(req.Input, &items); err != nil {
			return nil, fmt.Errorf("invalid input array: %w", err)
		}
		for i, item := range items {
			var err error
			messages, err = appendInputItem(messages, item)
			if err != nil {
				return nil, fmt.Errorf("input[%d]: %w", i, err)
			}
		}
		return messages, nil
	default:
		return nil, fmt.Errorf("unsupported input type %q", jsonType(req.Input))
	}
}

// appendInputItem 处理 input[] 的单个元素。
func appendInputItem(messages []map[string]any, item map[string]any) ([]map[string]any, error) {
	switch str(item["type"]) {
	case inputTypeFunctionCall:
		callID := str(item["call_id"])
		if callID == "" {
			callID = str(item["id"])
		}
		name := str(item["name"])
		if name == "" {
			return nil, fmt.Errorf("function_call item is missing name")
		}
		return appendToolCall(messages, map[string]any{
			"id":   callID,
			"type": "function",
			"function": map[string]any{
				"name":      name,
				"arguments": argumentsString(item["arguments"]),
			},
		}), nil
	case inputTypeFunctionCallOutput:
		return append(messages, map[string]any{
			"role":         "tool",
			"tool_call_id": str(item["call_id"]),
			"content":      toolOutputContent(item["output"]),
		}), nil
	case inputTypeCompaction:
		// 压缩项（本网关 /v1/responses/compact 产出，客户端原样回传）：解开自研载荷
		// 把摘要还原成一条上下文消息，插在它原本的位置上。
		//
		// 为什么要还原：官方该字段是 OpenAI 加密密文（只有 OpenAI 能解），网关无法
		// 读取；若直接丢弃，压缩后的历史就全丢了——客户端会以为已经压缩成功，而模型
		// 什么都看不到。故本网关用自己的载荷实现闭环（见 compact.go 包注释）。
		// 非本网关的密文（比如切 provider 带过来的）解不开 → 忽略该顶，不报错。
		summary, ok := DecodeCompactionPayload(str(item["encrypted_content"]))
		if !ok || strings.TrimSpace(summary) == "" {
			return messages, nil
		}
		return append(messages, map[string]any{
			"role":    "user",
			"content": compactionSummaryPrefix + summary,
		}), nil
	}

	// 其余（含显式 type=message）按 role 消息处理。Codex 的 item 可能省略 type。
	role := str(item["role"])
	if role == "" {
		role = "user"
	}
	content, err := convertContent(item["content"])
	if err != nil {
		return nil, err
	}
	// reasoning item（type=reasoning）只带 summary，无 role；忽略其内容而非报错，
	// 避免 Codex 回传历史时因未知 item 类型整体失败。
	if role == "" || (item["role"] == nil && item["content"] == nil) {
		return messages, nil
	}
	return append(messages, map[string]any{"role": role, "content": content}), nil
}

// appendToolCall 把一次 function call 挂到「最后一条 assistant」上；
// 末条不是 assistant 时先补一条空的 assistant（对齐 OpenAI 流式分片的组装语义）。
func appendToolCall(messages []map[string]any, call map[string]any) []map[string]any {
	if n := len(messages); n == 0 || str(messages[n-1]["role"]) != "assistant" {
		messages = append(messages, map[string]any{"role": "assistant"})
	}
	last := messages[len(messages)-1]
	existing, _ := last["tool_calls"].([]any)
	last["tool_calls"] = append(existing, call)
	return messages
}

// convertContent 把 Responses 内容（字符串或 parts 数组）转成 chat content。
// 纯文本 parts 收敛为字符串（上游对字符串 content 支持最好）；含多模态 part 时
// 保留数组形态并按 chat 命名映射（input_image → image_url 等）。
func convertContent(content any) (any, error) {
	switch v := content.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	case []any:
		return convertContentParts(v)
	default:
		return content, nil
	}
}

func convertContentParts(parts []any) (any, error) {
	out := make([]any, 0, len(parts))
	var textOnly strings.Builder
	onlyText := true
	for _, raw := range parts {
		part, ok := raw.(map[string]any)
		if !ok {
			onlyText = false
			out = append(out, raw)
			continue
		}
		switch str(part["type"]) {
		case "input_text", "output_text", "text":
			text := str(part["text"])
			textOnly.WriteString(text)
			out = append(out, map[string]any{"type": "text", "text": text})
		case "input_image":
			onlyText = false
			out = append(out, map[string]any{"type": "image_url", "image_url": imageURL(part)})
		default:
			onlyText = false
			out = append(out, part)
		}
	}
	if onlyText {
		return textOnly.String(), nil
	}
	return out, nil
}

// imageURL 兼容 Responses 的 image_url（字符串）与扁平 url/file_id/detail 形态。
func imageURL(part map[string]any) any {
	if v, ok := part["image_url"]; ok && v != nil {
		return v
	}
	out := map[string]any{}
	for _, k := range []string{"url", "file_id", "detail"} {
		if v, ok := part[k]; ok && v != nil {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return part
	}
	return out
}

// toolOutputContent 把 function_call_output.output 转成 chat tool 消息的 content。
// 字符串原样；对象/数组序列化为字符串（chat 的 tool content 是字符串或 parts）。
func toolOutputContent(output any) string {
	switch v := output.(type) {
	case nil:
		return ""
	case string:
		return v
	default:
		if b, err := json.Marshal(v); err == nil {
			return string(b)
		}
		return ""
	}
}

// argumentsString 归一 function 参数：字符串原样，对象序列化。
// 上游对 arguments 的期望是 JSON 字符串。
func argumentsString(v any) string {
	switch a := v.(type) {
	case nil:
		return ""
	case string:
		return a
	default:
		if b, err := json.Marshal(a); err == nil {
			return string(b)
		}
		return ""
	}
}

// convertTools 把 Responses 扁平工具定义转成 chat 的嵌套形态。
// Responses: {type:function, name, description, parameters}
// chat:      {type:function, function:{name, description, parameters}}
// 非 function 类型（web_search / custom 等）无 chat 等价物 → 丢弃并返回 nil 之外的标记。
func convertTools(raw json.RawMessage) ([]any, error) {
	if !hasJSON(raw) {
		return nil, nil
	}
	var tools []map[string]any
	if err := json.Unmarshal(raw, &tools); err != nil {
		return nil, fmt.Errorf("invalid tools: %w", err)
	}
	out := make([]any, 0, len(tools))
	for _, t := range tools {
		if str(t["type"]) != "function" {
			// 上游 / chat 协议无对应物（web_search/computer_use 等内联工具由
			// 服务端实现，网关无此能力）。静默丢弃可让请求继续可用（Codex 会
			// 自动降级为本地工具），比整体 400 更实用。
			continue
		}
		fn := map[string]any{"name": str(t["name"])}
		if d, ok := t["description"]; ok && d != nil {
			fn["description"] = d
		}
		if p, ok := t["parameters"]; ok && p != nil {
			fn["parameters"] = p
		} else {
			fn["parameters"] = map[string]any{"type": "object", "properties": map[string]any{}}
		}
		out = append(out, map[string]any{"type": "function", "function": fn})
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// convertToolChoice 把 Responses 的 tool_choice（字符串或 {type:function,name}）
// 转成 chat 形态；后者需嵌套为 {type:function, function:{name}}。
func convertToolChoice(raw json.RawMessage) (any, error) {
	if !hasJSON(raw) {
		return nil, nil
	}
	switch jsonType(raw) {
	case "string":
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return nil, fmt.Errorf("invalid tool_choice: %w", err)
		}
		return s, nil
	case "object":
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("invalid tool_choice: %w", err)
		}
		if str(m["type"]) == "function" {
			if name := str(m["name"]); name != "" {
				return map[string]any{
					"type":     "function",
					"function": map[string]any{"name": name},
				}, nil
			}
		}
		return m, nil
	default:
		return nil, nil
	}
}

// reasoningEffort 提取 reasoning.effort 并映射到上游认的档位。
// Responses 允许 "none"；上游档位表（upstream/payload.go effortRank）用 "off"。
func reasoningEffort(raw json.RawMessage) string {
	if !hasJSON(raw) {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return ""
	}
	effort := strings.TrimSpace(str(m["effort"]))
	if effort == "none" {
		return "off"
	}
	return effort
}

// textToResponseFormat 把 text.format 转成 chat 的 response_format。
func textToResponseFormat(raw json.RawMessage) map[string]any {
	if !hasJSON(raw) {
		return nil
	}
	var text map[string]any
	if err := json.Unmarshal(raw, &text); err != nil {
		return nil
	}
	format, ok := text["format"].(map[string]any)
	if !ok {
		return nil
	}
	formatType := strings.TrimSpace(str(format["type"]))
	if formatType == "" {
		return nil
	}
	out := map[string]any{"type": formatType}
	if formatType == "json_schema" {
		// chat 的 json_schema 需要 {name, schema, strict}；Responses 的 format
		// 直接携带这些字段，原样搬运即可。
		if _, ok := format["json_schema"]; ok {
			out["json_schema"] = format["json_schema"]
		} else {
			inner := map[string]any{}
			for _, k := range []string{"name", "schema", "strict"} {
				if v, ok := format[k]; ok {
					inner[k] = v
				}
			}
			if len(inner) > 0 {
				out["json_schema"] = inner
			}
		}
	}
	return out
}

// ---------- JSON 小工具 ----------

func hasJSON(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	return s != "" && s != "null"
}

func jsonType(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return ""
	}
	switch s[0] {
	case '{':
		return "object"
	case '[':
		return "array"
	case '"':
		return "string"
	case 't', 'f':
		return "boolean"
	default:
		return "number"
	}
}

func jsonValue(raw json.RawMessage) any {
	if !hasJSON(raw) {
		return nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil
	}
	return v
}

func rawString(raw json.RawMessage) (string, bool) {
	if !hasJSON(raw) {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

// str 宽松取字符串：nil → ""，数字/布尔转字面量（兼容上游把 id 写成数字）。
func str(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	case float64:
		if x == float64(int64(x)) {
			return fmt.Sprintf("%d", int64(x))
		}
		return fmt.Sprintf("%v", x)
	case bool:
		if x {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprintf("%v", x)
	}
}

// positiveNumber 只在 >0 时返回整数（0/null 语义是「未设置」，不下发）。
func positiveNumber(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		if x > 0 {
			return int64(x), true
		}
	case int64:
		if x > 0 {
			return x, true
		}
	case int:
		if x > 0 {
			return int64(x), true
		}
	}
	return 0, false
}
