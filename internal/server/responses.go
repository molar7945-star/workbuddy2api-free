// responses.go 提供两个 Responses 协议入口：
//
//	POST /v1/responses          OpenAI Responses API（Codex CLI 等）
//	POST /v1/responses/compact  对话压缩（老版本 Codex 的 Remote v1 协议；见下）
//
// 实现方式：上游（WorkBuddy / CodeBuddy）只提供 chat/completions 协议，故
// Responses 支持 = 网关边界的双向协议翻译：
//
//	入站 Responses/Compact 请求体 --responses.Convert*Request--> chat 请求体 --relay 主循环--> 上游
//	上游 chat SSE / 聚合结果 --responses.WriteStream / FromChatCompletion / BuildCompactResponse--> Responses 输出
//
// 除了这三处形态转换，relay 主循环（选号、粘性、轮转、降级、成本记账、错误策略）
// 与 /v1/chat/completions 完全共用——三种协议共享同一套账号健康与计费语义。
//
// # compact 端点的定位
//
// 新版 Codex（0.157.1 实测）对 custom provider 走「本地压缩」：普通 /v1/responses +
// 摘要提示词，不调本端点；remote_compaction_v2 需要 OpenAI 侧加密载荷（网关无法伪造）。
// 保留 /v1/responses/compact 是为了兼容**老版本客户端**的 Remote v1 协议：有调用时给出
// 结构合法的 CompactedResponse（object=response.compaction），而不是 404 硬失败；
// 其 encrypted_content 为本网关自研载荷，回传到 /v1/responses 时由转换器还原为上下文
// 摘要（闭环），细节与限制见 internal/responses/compact.go 包注释。
//
// # 已知限制（有意不静默降级）
//
// 无状态：previous_response_id / conversation / prompt 依赖服务端保存会话，而上游为
// 无状态 chat。请求带全量 input 时忽略这些字段；仅当 input 缺失（真的只能依赖服务端
// 历史）时返回 400，而不是静默丢上下文。
package server

import (
	"errors"
	"io"
	"net/http"

	"workbuddy2api/internal/responses"
)

// responses POST /v1/responses。
func (h *Handler) responses(w http.ResponseWriter, r *http.Request) {
	h.relay(w, r, newResponsesOutcome())
}

// responsesCompact POST /v1/responses/compact（非流式）。
func (h *Handler) responsesCompact(w http.ResponseWriter, r *http.Request) {
	h.relay(w, r, newResponsesCompactOutcome())
}

// newResponsesOutcome 构造 Responses 协议的出站形态。
//
// 每次请求新建（而不是包级共享）：compact 的 outcome 需要携带请求级状态
// （CompactState），共享会跨并发请求串数据。
func newResponsesOutcome() relayOutcome {
	return relayOutcome{
		ConvertBody: responses.ConvertRequest,
		Stream: func(w http.ResponseWriter, rdr io.Reader, meta outcomeMeta) error {
			return responses.WriteStream(w, rdr, responses.Meta{Model: meta.Model})
		},
		NonStream: func(resp map[string]any, meta outcomeMeta) any {
			return responses.FromChatCompletion(resp, responses.Meta{Model: meta.Model})
		},
	}
}

// newResponsesCompactOutcome 构造 compact 的出站形态（unary：只走非流式分支）。
func newResponsesCompactOutcome() relayOutcome {
	st := &responses.CompactState{}
	return relayOutcome{
		// ConvertBody 负责把 compact 请求改成「一次摘要调用」，并记录原始 input 供
		// 响应阶段组装 output；遇到 stream:true 会返回错误 → relay 回 400。
		ConvertBody: func(body []byte) ([]byte, error) {
			return responses.ConvertCompactRequest(body, st)
		},
		// 不可达：ConvertCompactRequest 已拒绝 stream:true，故 relay 不会走流式分支。
		// 保留兜底错误而不是 nil，避免将来改判定逻辑时静默走空实现。
		Stream: func(http.ResponseWriter, io.Reader, outcomeMeta) error {
			return errors.New("/v1/responses/compact is unary (non-streaming)")
		},
		NonStream: func(resp map[string]any, _ outcomeMeta) any {
			usage, _ := resp["usage"].(map[string]any)
			return responses.BuildCompactResponse(responses.AssistantText(resp), usage, st)
		},
	}
}
