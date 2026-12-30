// compact.go 实现 POST /v1/responses/compact（OpenAI 对话压缩端点）的兼容支持。
//
// # 为什么需要它
//
// Codex 有三条压缩路径（codex-rs/core/src/tasks/compact.rs）：
//
//   - Remote v2：普通 /v1/responses 流里追加 {"type":"compaction_trigger"}，服务端回
//     一个带 OpenAI 加密载荷的 compaction 项。加密载荷是 OpenAI 侧生成/可解的，网关
//     无法伪造，故此路径不支持（新版 Codex 默认走它，仅在 provider 被判定为
//     OpenAI/Azure 且该能力可用时才选，实测 custom provider 走本地压缩）。
//   - Remote v1：非流式 POST {base_url}/responses/compact，即本文件实现的端点。
//     老版本 Codex（v2 之前）使用；新版本已从代码中移除该分支。
//   - Local：普通 /v1/responses + 摘要提示词，客户端自行压缩。custom provider 走这条。
//
// 也就是说：本端点主要为**老版本客户端的协议兼容**而保留——有客户端调用时给出结构
// 合法的 CompactedResponse，而不是 404 硬失败。
//
// # 与官方语义的差距（有意为之，且不可消除）
//
// 官方压缩项里是 encrypted_content：由 OpenAI 加密、只能由 OpenAI 解开的上下文载荷。
// 网关没有（也不可能有）该密钥，因此：
//
//   - 我们产出的是**自研不透明载荷**（同样放在 encrypted_content 字段里），内容是本
//     次摘要的 base64 编码 JSON；
//   - 客户端（Codex 只把它当不透明字符串保存并回传）能正常带走它；
//   - 下一次请求里该 compaction 项回到本网关的 /v1/responses 时，由 request.go 解码
//     并还原为一条上下文消息 → 压缩语义闭环、客户端无感。
//
// 因此：客户端视角与官方一致（原样回传即可），但内容不是 OpenAI 可解的密文；若把该
// 项交给真正的 OpenAI 服务端则无法解析（跨 provider 切换场景，属预期内限制）。
package responses

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
)

// CompactState 保存单次 compact 请求中「响应阶段才需要」的原始信息。
// ConvertCompactRequest 填充，BuildCompactResponse 读取。
//
// 存在的原因：relay 主循环把「请求体转换」与「响应体转换」拆成两个回调，且响应回调
// 只拿到上游聚合结果；而 CompactedResponse.output 需要保留原始 input 里的用户消息。
type CompactState struct {
	// Model 客户端请求的模型名（响应兜底用）。
	Model string
	// RetainedUserMessages 原始 input 中的用户消息项（官方 output = 用户消息列表 + 压缩项）。
	RetainedUserMessages []any
}

// 压缩项类型名与官方 object 类型。
const (
	itemTypeCompaction   = "compaction"
	objectCompaction     = "response.compaction"
	compactionPayloadTag = "wb2a_compaction"
	compactionPayloadVer = 1
)

// DefaultCompactInstructions 客户端未提供 instructions 时使用的压缩指令。
// 语义对齐官方"把长对话压成可继续的摘要"：保留目标、决定、未完成项与关键上下文，
// 丢弃寒暄与重复内容。
const DefaultCompactInstructions = "You are compacting a long conversation so it can continue in a smaller context. " +
	"Write a dense summary that preserves: the user's goals and constraints, decisions already made, " +
	"files/paths/symbols touched, commands run and their outcomes, current state of the work, and any " +
	"unfinished steps or open questions. Drop greetings, repetition, and superseded attempts. " +
	"Answer with the summary only, no preamble."

// CompactRequest compact 请求体中网关关心的字段（对齐官方 ResponseCompactParams 与
// Codex compact 对等字段）。
type CompactRequest struct {
	Model        string          `json:"model"`
	Input        json.RawMessage `json:"input"`
	Instructions json.RawMessage `json:"instructions"`
	Stream       json.RawMessage `json:"stream"`
	// 以下字段官方存在但压缩场景无意义（压缩不调工具、不产出结构化输出）：
	// 显式忽略而不是报错，避免老客户端因多带字段而失败。
	PreviousResponseID string          `json:"previous_response_id"`
	Tools              json.RawMessage `json:"tools"`
	ToolChoice         json.RawMessage `json:"tool_choice"`
	Reasoning          json.RawMessage `json:"reasoning"`
	Text               json.RawMessage `json:"text"`
	ServiceTier        string          `json:"service_tier"`
	PromptCacheKey     json.RawMessage `json:"prompt_cache_key"`
	Metadata           json.RawMessage `json:"metadata"`
}

// ConvertCompactRequest 把 compact 请求体转成「一次摘要调用」的 chat 请求体。
//
// 与 ConvertRequest 的差异：
//   - 走的是普通 chat 请求：system=压缩指令，其余为对话消息；
//   - 丢弃 tools / tool_choice / text（压缩不应触发工具调用、不产出结构化输出）；
//   - 拒绝 stream=true：官方 compact 是非流式（unary），流式语义无定义。
//
// st 非 nil 时会被填充，供 BuildCompactResponse 组装 output。
func ConvertCompactRequest(in []byte, st *CompactState) ([]byte, error) {
	if len(in) == 0 {
		return nil, fmt.Errorf("empty request body")
	}
	var req CompactRequest
	if err := json.Unmarshal(in, &req); err != nil {
		return nil, fmt.Errorf("invalid JSON body: %w", err)
	}
	if strings.TrimSpace(req.Model) == "" {
		return nil, fmt.Errorf("model is required")
	}
	// 非流式是官方契约（codex-rs: IsStream() == false）。显式带 stream:true 属于
	// 客户端用法错误 → 明确 400，而不是悄悄按非流式处理。
	if isTrue(req.Stream) {
		return nil, fmt.Errorf("/v1/responses/compact is unary (non-streaming): remove \"stream\": true")
	}
	if !hasJSON(req.Input) {
		return nil, fmt.Errorf("input is required")
	}

	// 复用主对话的输入语义：instructions → system，input（字符串/数组）→ messages
	// （message / function_call / function_call_output 全部按同一套规则翻译）。
	base := &Request{
		Model:        req.Model,
		Input:        req.Input,
		Instructions: req.Instructions,
	}
	if !hasJSON(base.Instructions) {
		// 客户端未给压缩指令 → 用内置默认指令。官方此字段为 instructions（压缩指令），
		// 而非对话的 system；缺省时必须补，否则模型不知道要做压缩。
		base.Instructions = json.RawMessage(quoteJSON(DefaultCompactInstructions))
	}
	messages, err := buildMessages(base)
	if err != nil {
		return nil, err
	}

	out := map[string]any{
		"model":    req.Model,
		"messages": messages,
		// 压缩不调用工具：显式不带 tools/tool_choice。
		"stream": false,
	}
	// service_tier / prompt_cache_key 与压缩无关但无害，透传以便命中上游前缀缓存
	// （压缩请求的输入往往极长，缓存命中能显著降本）。
	if strings.TrimSpace(req.ServiceTier) != "" {
		out["service_tier"] = req.ServiceTier
	}
	if v := jsonValue(req.PromptCacheKey); v != nil {
		out["prompt_cache_key"] = v
	}
	body, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("marshal compact chat request: %w", err)
	}

	if st != nil {
		st.Model = req.Model
		st.RetainedUserMessages = retainedUserMessages(req.Input)
	}
	return body, nil
}

// retainedUserMessages 提取 input 中的用户消息项，供 CompactedResponse.output 使用。
//
// 官方语义（responses.compact 文档）：output = "a list of all user messages, followed by
// a single compaction item"。客户端随后把 output 当作下一轮的 input 回传。因此这里保留
// 原样 item（不改写内容），只挑出 user 消息；函数调用/工具结果等体积大且无需保留的项
// 由摘要承载。
func retainedUserMessages(input json.RawMessage) []any {
	if jsonType(input) != "array" {
		if s, ok := rawString(input); ok {
			// input 为字符串：等价于一条用户消息。
			return []any{map[string]any{
				"type":    inputTypeMessage,
				"role":    "user",
				"content": []any{map[string]any{"type": "input_text", "text": s}},
			}}
		}
		return nil
	}
	var items []map[string]any
	if err := json.Unmarshal(input, &items); err != nil {
		return nil
	}
	out := make([]any, 0, len(items))
	for _, item := range items {
		// 用户消息：显式 type=message 或省略 type 且 role=user。
		if str(item["role"]) != "user" {
			continue
		}
		if t := str(item["type"]); t != "" && t != inputTypeMessage {
			continue
		}
		out = append(out, item)
	}
	return out
}

// BuildCompactResponse 组装官方 CompactedResponse。
//
// 结构（对齐官方）：{id, created_at, object:"response.compaction", output:[...], usage}
// output = 保留的用户消息 + 末尾一个 compaction 项。
func BuildCompactResponse(summary string, usage map[string]any, st *CompactState) map[string]any {
	return map[string]any{
		// 响应 id 用 resp_ 前缀（对齐官方示例）；压缩项自身用 cmp_ 前缀。
		"id":         fmt.Sprintf("resp_%s", randomSuffix()),
		"object":     objectCompaction,
		"created_at": nowUnix(),
		"output":     compactOutput(summary, st),
		"usage":      responsesUsageFromChat(usage),
	}
}

// compactOutput 组装 output：保留的用户消息 + 末尾一个压缩项（官方语义）。
func compactOutput(summary string, st *CompactState) []any {
	retained := []any(nil)
	if st != nil {
		retained = st.RetainedUserMessages
	}
	output := make([]any, 0, len(retained)+1)
	output = append(output, retained...)
	output = append(output, compactionItem(summary))
	return output
}

// compactionItem 构造压缩项。encrypted_content 装载自研载荷（见包注释）。
func compactionItem(summary string) map[string]any {
	return map[string]any{
		"type":              itemTypeCompaction,
		"id":                fmt.Sprintf("cmp_%s", randomSuffix()),
		"encrypted_content": encodeCompactionPayload(summary),
	}
}

// compactionPayload 自研压缩载荷（放进 encrypted_content 的 base64 内容）。
type compactionPayload struct {
	Tag     string `json:"wb2a_compaction"`
	Version int    `json:"v"`
	Summary string `json:"summary"`
}

// encodeCompactionPayload 把摘要编码为不透明字符串（base64url JSON）。
// 用 base64 而非明文：避免模型/日志把它当普通文本误读，也便于识别"非本网关产出"的
// 载荷（真实 OpenAI 密文同样长得像随机串，解码会失败 → 走降级分支）。
func encodeCompactionPayload(summary string) string {
	raw, err := json.Marshal(compactionPayload{
		Tag:     compactionPayloadTag,
		Version: compactionPayloadVer,
		Summary: summary,
	})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// DecodeCompactionPayload 解码本网关产出的压缩载荷。
// ok=false 表示该字符串不是本网关产出的载荷（例如真正的 OpenAI 密文），调用方应
// 走降级分支而不是报错。
func DecodeCompactionPayload(encoded string) (string, bool) {
	s := strings.TrimSpace(encoded)
	if s == "" {
		return "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		// 兼容带 padding 的 base64url / 标准 base64 变体。
		if raw, err = base64.StdEncoding.DecodeString(s); err != nil {
			return "", false
		}
	}
	var p compactionPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return "", false
	}
	if p.Tag != compactionPayloadTag || p.Version != compactionPayloadVer {
		return "", false
	}
	return p.Summary, true
}

// AssistantText 取上游聚合结果里的助手正文（摘要内容）。
// 只取 content，不含 reasoning_content——思考过程不能当摘要回灌上下文。
func AssistantText(resp map[string]any) string {
	choices, ok := resp["choices"].([]any)
	if !ok || len(choices) == 0 {
		return ""
	}
	c, ok := choices[0].(map[string]any)
	if !ok {
		return ""
	}
	msg, ok := c["message"].(map[string]any)
	if !ok {
		return ""
	}
	return strings.TrimSpace(messageText(msg["content"]))
}

// responsesUsageFromChat 上游 usage → Responses usage（与 responses 主路径同口径，
// 复用 streamState.usageObject 以免两处漂移）。
func responsesUsageFromChat(u map[string]any) map[string]any {
	if u == nil {
		return nil
	}
	return (&streamState{usage: u}).usageObject()
}

// isTrue 判断 JSON 原始值是否为布尔 true（compact 的 stream 字段防御）。
func isTrue(raw json.RawMessage) bool {
	if !hasJSON(raw) {
		return false
	}
	var b bool
	return json.Unmarshal(raw, &b) == nil && b
}
