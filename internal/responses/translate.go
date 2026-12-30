// translate.go 实现「出站方向」：把上游 chat/completions 的输出翻译成
// OpenAI Responses 形态。
//
// 两种输出形态：
//   - 流式：上游 SSE（chat.completion.chunk）→ Responses 事件流（response.created /
//     response.output_item.added / *_delta / *_done / response.completed）
//   - 非流式：上游聚合结果（chat.completion）→ Responses 对象（output[] + usage）
//
// 事件名与载荷结构对齐 OpenAI Responses 协议（并被 Codex CLI 消费）：
// 同一套语义亦为 new-api 等网关实现所采用，字段命名以官方 Responses schema 为准。
package responses

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Responses 流式事件名。
const (
	eventCreated               = "response.created"
	eventCompleted             = "response.completed"
	eventFailed                = "response.failed"
	eventIncomplete            = "response.incomplete"
	eventOutputItemAdded       = "response.output_item.added"
	eventOutputItemDone        = "response.output_item.done"
	eventOutputTextDelta       = "response.output_text.delta"
	eventOutputTextDone        = "response.output_text.done"
	eventFunctionArgsDelta     = "response.function_call_arguments.delta"
	eventFunctionArgsDone      = "response.function_call_arguments.done"
	eventReasoningSummaryDelta = "response.reasoning_summary_text.delta"
	eventReasoningSummaryDone  = "response.reasoning_summary_text.done"
)

// Responses 输出项类型。
const (
	itemTypeMessage      = "message"
	itemTypeReasoning    = "reasoning"
	itemTypeFunctionCall = "function_call"
)

// Meta 翻译层构造响应头所需的上下文。
type Meta struct {
	Model string // 客户端请求的模型名（原样，含 realm 前缀）
}

// WriteStream 把上游 chat SSE 流翻译成 Responses 事件流写出。
// r 通常是 upstream.Stream 之前的分片读取器（含 usage 观测包装）。
func WriteStream(w http.ResponseWriter, r io.Reader, meta Meta) error {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	flusher, _ := w.(http.Flusher)

	st := newStreamState(meta)
	// emit 写一个事件（event: 行 + data: 行 + 空行）并 flush。
	emit := func(payload map[string]any) error {
		raw, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if _, err := io.WriteString(w, "event: "+str(payload["type"])+"\n"); err != nil {
			return err
		}
		if _, err := io.WriteString(w, "data: "+string(raw)+"\n\n"); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}

	br := bufio.NewReaderSize(r, 64*1024)
	validFrames := 0
	for {
		line, err := br.ReadString('\n')
		trimmed := strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(trimmed, "data: [DONE]"):
			// 上游显式结束：不再读后续字节。
			goto done
		case strings.HasPrefix(trimmed, "data: "):
			payload := strings.TrimPrefix(trimmed, "data: ")
			var chunk map[string]any
			if json.Unmarshal([]byte(payload), &chunk) != nil {
				break
			}
			validFrames++
			if eerr := st.consume(chunk, emit); eerr != nil {
				return eerr
			}
		case trimmed != "":
			// 注释行（上游 ": heartbeat" 保活）：原样转发。
			// 丢弃会让长思考/长工具参数生成期间客户端长时间收不到字节，
			// 触发其流空闲超时（Codex 有 stream idle timeout）。
			if _, werr := io.WriteString(w, trimmed+"\n\n"); werr != nil {
				return werr
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
	}

done:
	// 收尾：关闭未完成项并写 response.completed。
	// 空流（0 有效帧）时上游什么都没给 → 写 response.failed，避免客户端空等。
	if validFrames == 0 {
		// 空流：上游一个有效分片都没有。写出 response.failed 让客户端有明确收尾，
		// 同时返回 error 供调用方记录（与 upstream.Stream 对空流返回 error 同口径）。
		if err := st.fail("empty upstream stream", emit); err != nil {
			return err
		}
		return fmt.Errorf("upstream stream contained no valid data events")
	}
	return st.finish(emit)
}

// streamState 维护「chat 分片 → Responses 事件」的翻译状态。
//
// 上游分片是 OpenAI chat 语义（delta.reasoning_content / delta.content /
// delta.tool_calls），Responses 侧则是「有序输出项 + 每项的事件序列」。
// 因此状态机按「当前打开的项」推进：切换项类型时先关闭当前项（发 *_done +
// output_item.done），再打开新项（发 output_item.added）。
type streamState struct {
	meta Meta

	id      string
	model   string
	created int64
	seq     int

	createdSent bool

	// 输出项游标：下一个新项的 output_index。
	nextIndex int
	// openKind 当前打开的项类型（"" 表示无）。
	openKind string
	// openIndex 当前打开项的 output_index；openID 其 item id。
	openIndex int
	openID    string

	reasoning strings.Builder
	text      strings.Builder

	// 工具调用：按 chat 的 tool_call index 聚合（id/name 首片给出，arguments 逐片累积）。
	toolOrder []int
	tools     map[int]*toolState

	usage        map[string]any
	finishReason string
	completed    bool
}

type toolState struct {
	index     int
	id        string
	name      string
	arguments strings.Builder
	outputIdx int
	opened    bool
	done      bool
}

func newStreamState(meta Meta) *streamState {
	return &streamState{meta: meta, tools: map[int]*toolState{}}
}

// consume 处理单个 chat 分片。
func (s *streamState) consume(chunk map[string]any, emit func(map[string]any) error) error {
	// 上游错误帧（error-passthrough）：直接转 response.failed。
	if e, ok := chunk["error"]; ok && e != nil {
		msg := ""
		code := "upstream_error"
		if m, ok := e.(map[string]any); ok {
			msg = str(m["message"])
			if c := str(m["code"]); c != "" {
				code = c
			}
		} else {
			msg = str(e)
		}
		return s.failWith(code, msg, emit)
	}

	if s.id == "" {
		if v := str(chunk["id"]); v != "" {
			s.id = v
		}
	}
	if s.model == "" {
		if v := str(chunk["model"]); v != "" {
			s.model = v
		}
	}
	if s.created == 0 {
		if v, ok := chunk["created"].(float64); ok && v > 0 {
			s.created = int64(v)
		}
	}
	if u, ok := chunk["usage"].(map[string]any); ok && u != nil {
		s.usage = u
	}

	// 首个有效分片即发 response.created（保证客户端尽早拿到 response id）。
	if !s.createdSent {
		if err := emit(responseEnvelope(s, eventCreated, s.responseObject("in_progress", nil, nil))); err != nil {
			return err
		}
		s.createdSent = true
	}

	choices, _ := chunk["choices"].([]any)
	for _, raw := range choices {
		c, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if fr := str(c["finish_reason"]); fr != "" {
			s.finishReason = fr
		}
		delta, ok := c["delta"].(map[string]any)
		if !ok {
			continue
		}
		// 思考内容（上游 reasoning_content）。
		if v := str(delta["reasoning_content"]); v != "" {
			if err := s.openReasoning(emit); err != nil {
				return err
			}
			s.reasoning.WriteString(v)
			if err := emit(s.event(eventReasoningSummaryDelta, map[string]any{
				"item_id":       s.openID,
				"output_index":  s.openIndex,
				"summary_index": 0,
				"delta":         v,
			})); err != nil {
				return err
			}
		}
		// 正文内容。
		if v := str(delta["content"]); v != "" {
			if err := s.openMessage(emit); err != nil {
				return err
			}
			s.text.WriteString(v)
			if err := emit(s.event(eventOutputTextDelta, map[string]any{
				"item_id":       s.openID,
				"output_index":  s.openIndex,
				"content_index": 0,
				"delta":         v,
			})); err != nil {
				return err
			}
		}
		// 工具调用（tool_calls 数组；含 id/name 的首片与只带 arguments 的续片）。
		if tcs, ok := delta["tool_calls"].([]any); ok {
			for _, traw := range tcs {
				tc, ok := traw.(map[string]any)
				if !ok {
					continue
				}
				if err := s.consumeToolCall(tc, emit); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// consumeToolCall 处理 tool_calls 分片中的一个元素。
func (s *streamState) consumeToolCall(tc map[string]any, emit func(map[string]any) error) error {
	idx := 0
	if v, ok := tc["index"].(float64); ok {
		idx = int(v)
	}
	t := s.tools[idx]
	if t == nil {
		t = &toolState{index: idx}
		s.tools[idx] = t
		s.toolOrder = append(s.toolOrder, idx)
	}
	if v := str(tc["id"]); v != "" && t.id == "" {
		t.id = v
	}
	if fn, ok := tc["function"].(map[string]any); ok {
		if v := str(fn["name"]); v != "" && t.name == "" {
			t.name = v
		}
		if args := str(fn["arguments"]); args != "" {
			// 首片先建项（此时 name 已就绪），再发参数增量。
			if err := s.openToolCall(t, emit); err != nil {
				return err
			}
			t.arguments.WriteString(args)
			return emit(s.event(eventFunctionArgsDelta, map[string]any{
				"item_id":      t.itemID(),
				"output_index": t.outputIdx,
				"delta":        args,
			}))
		}
	}
	// 只为 id/name 的首片：建立输出项但无参数增量。
	return s.openToolCall(t, emit)
}

// openReasoning 打开（或保持）reasoning 输出项。
func (s *streamState) openReasoning(emit func(map[string]any) error) error {
	if s.openKind == itemTypeReasoning {
		return nil
	}
	if err := s.closeOpen(emit); err != nil {
		return err
	}
	s.openKind = itemTypeReasoning
	s.openIndex = s.nextIndex
	s.openID = s.itemID(itemTypeReasoning)
	s.nextIndex++
	return emit(s.event(eventOutputItemAdded, map[string]any{
		"output_index": s.openIndex,
		"item": map[string]any{
			"type":    itemTypeReasoning,
			"id":      s.openID,
			"status":  "in_progress",
			"summary": []any{},
		},
	}))
}

// openMessage 打开（或保持）message 输出项。
func (s *streamState) openMessage(emit func(map[string]any) error) error {
	if s.openKind == itemTypeMessage {
		return nil
	}
	if err := s.closeOpen(emit); err != nil {
		return err
	}
	s.openKind = itemTypeMessage
	s.openIndex = s.nextIndex
	s.openID = s.itemID(itemTypeMessage)
	s.nextIndex++
	return emit(s.event(eventOutputItemAdded, map[string]any{
		"output_index": s.openIndex,
		"item": map[string]any{
			"type":    itemTypeMessage,
			"id":      s.openID,
			"status":  "in_progress",
			"role":    "assistant",
			"content": []any{},
		},
	}))
}

// openToolCall 打开（或保持）某个 function_call 输出项。
func (s *streamState) openToolCall(t *toolState, emit func(map[string]any) error) error {
	if t.opened {
		return nil
	}
	if err := s.closeOpen(emit); err != nil {
		return err
	}
	t.opened = true
	t.outputIdx = s.nextIndex
	s.nextIndex++
	s.openKind = itemTypeFunctionCall
	s.openIndex = t.outputIdx
	s.openID = t.itemID()
	return emit(s.event(eventOutputItemAdded, map[string]any{
		"output_index": t.outputIdx,
		"item": map[string]any{
			"type":      itemTypeFunctionCall,
			"id":        t.itemID(),
			"status":    "in_progress",
			"call_id":   t.callID(),
			"name":      t.name,
			"arguments": "",
		},
	}))
}

// closeOpen 关闭当前打开的项：先发该项的「内容完成」事件，再发 output_item.done。
func (s *streamState) closeOpen(emit func(map[string]any) error) error {
	switch s.openKind {
	case itemTypeReasoning:
		text := s.reasoning.String()
		if err := emit(s.event(eventReasoningSummaryDone, map[string]any{
			"item_id":       s.openID,
			"output_index":  s.openIndex,
			"summary_index": 0,
			"text":          text,
		})); err != nil {
			return err
		}
		if err := emit(s.event(eventOutputItemDone, map[string]any{
			"output_index": s.openIndex,
			"item":         reasoningItem(s.openID, text, "completed"),
		})); err != nil {
			return err
		}
	case itemTypeMessage:
		text := s.text.String()
		if err := emit(s.event(eventOutputTextDone, map[string]any{
			"item_id":       s.openID,
			"output_index":  s.openIndex,
			"content_index": 0,
			"text":          text,
		})); err != nil {
			return err
		}
		if err := emit(s.event(eventOutputItemDone, map[string]any{
			"output_index": s.openIndex,
			"item":         messageItem(s.openID, text, "completed"),
		})); err != nil {
			return err
		}
	case itemTypeFunctionCall:
		t := s.tools[indexByOutput(s.toolOrder, s.tools, s.openIndex)]
		if t == nil {
			break
		}
		args := t.arguments.String()
		if err := emit(s.event(eventFunctionArgsDone, map[string]any{
			"item_id":      t.itemID(),
			"output_index": t.outputIdx,
			"arguments":    args,
		})); err != nil {
			return err
		}
		t.done = true
		if err := emit(s.event(eventOutputItemDone, map[string]any{
			"output_index": t.outputIdx,
			"item":         functionCallItem(t.itemID(), t.callID(), t.name, args, "completed"),
		})); err != nil {
			return err
		}
	}
	s.openKind = ""
	return nil
}

// finish 收尾：关闭未完成项 + 未打开的工具项，写 response.completed。
func (s *streamState) finish(emit func(map[string]any) error) error {
	if !s.createdSent {
		if err := emit(responseEnvelope(s, eventCreated, s.responseObject("in_progress", nil, nil))); err != nil {
			return err
		}
		s.createdSent = true
	}
	// 只带 id/name、没有任何 arguments 片的工具调用：仍需建立输出项（否则该次
	// 工具调用在 Responses 侧彻底消失，Codex 会以为模型没调用工具）。
	for _, idx := range s.toolOrder {
		t := s.tools[idx]
		if t == nil || t.opened {
			continue
		}
		if err := s.openToolCall(t, emit); err != nil {
			return err
		}
	}
	if err := s.closeOpen(emit); err != nil {
		return err
	}
	status := "completed"
	var incomplete map[string]any
	switch s.finishReason {
	case "length":
		status = "incomplete"
		incomplete = map[string]any{"reason": "max_output_tokens"}
	case "content_filter":
		status = "incomplete"
		incomplete = map[string]any{"reason": "content_filter"}
	}
	s.completed = true
	body := s.responseObject(status, s.items(status), s.usageObject())
	if incomplete != nil {
		body["incomplete_details"] = incomplete
	}
	// 官方对截断场景发 response.incomplete；为兼容未处理该事件的客户端
	// （Codex 历来按 completed 收尾），统一发 response.completed，截断信息由
	// status=incomplete + incomplete_details.reason 表达。
	return emit(responseEnvelope(s, eventCompleted, body))
}

// fail 空流兜底：没有可用分片时以 response.failed 收尾。
func (s *streamState) fail(msg string, emit func(map[string]any) error) error {
	return s.failWith("upstream_error", msg, emit)
}

func (s *streamState) failWith(code, msg string, emit func(map[string]any) error) error {
	if !s.createdSent {
		if err := emit(responseEnvelope(s, eventCreated, s.responseObject("in_progress", nil, nil))); err != nil {
			return err
		}
		s.createdSent = true
	}
	body := s.responseObject("failed", s.items("failed"), s.usageObject())
	body["error"] = map[string]any{"code": code, "message": msg}
	return emit(responseEnvelope(s, eventFailed, body))
}

// items 汇总已产生的输出项（按 output_index 顺序）。
func (s *streamState) items(status string) []any {
	out := make([]any, 0, 1+len(s.toolOrder))
	if s.reasoning.Len() > 0 {
		out = append(out, reasoningItem(s.itemID(itemTypeReasoning), s.reasoning.String(), status))
	}
	if s.text.Len() > 0 {
		out = append(out, messageItem(s.itemID(itemTypeMessage), s.text.String(), status))
	}
	for _, idx := range s.toolOrder {
		t := s.tools[idx]
		if t == nil {
			continue
		}
		out = append(out, functionCallItem(t.itemID(), t.callID(), t.name, t.arguments.String(), status))
	}
	return out
}

// responseObject 构造 Responses 响应体（created/流式共用，字段集对齐官方 schema）。
func (s *streamState) responseObject(status string, output []any, usage map[string]any) map[string]any {
	if output == nil {
		output = []any{}
	}
	model := s.model
	if model == "" {
		model = s.meta.Model
	}
	return map[string]any{
		"id":                   s.responseID(),
		"object":               "response",
		"created_at":           s.createdAt(),
		"status":               status,
		"model":                model,
		"output":               output,
		"usage":                usage,
		"error":                nil,
		"incomplete_details":   nil,
		"instructions":         nil,
		"max_output_tokens":    0,
		"parallel_tool_calls":  false,
		"previous_response_id": nil,
		"reasoning":            nil,
		"store":                false,
		"temperature":          0,
		"tool_choice":          nil,
		"tools":                nil,
		"top_p":                0,
		"truncation":           nil,
		"user":                 nil,
		"metadata":             nil,
	}
}

// envelope 给事件载荷加上 type 与 sequence_number（官方事件均带递增序号）。
func (s *streamState) envelope(eventType string, payload map[string]any) map[string]any {
	payload["type"] = eventType
	payload["sequence_number"] = s.nextSeq()
	return payload
}

// event 构造「带 item/output_index 定位信息」的事件载荷。
func (s *streamState) event(eventType string, fields map[string]any) map[string]any {
	return s.envelope(eventType, fields)
}

func (s *streamState) nextSeq() int {
	n := s.seq
	s.seq++
	return n
}

func (s *streamState) responseID() string {
	if s.id != "" {
		return s.id
	}
	// 上游未给 id（极端情况）：生成一个稳定的本地 id，保证 created/completed 一致。
	s.id = fmt.Sprintf("resp_%d", time.Now().UnixNano())
	return s.id
}

func (s *streamState) createdAt() int64 {
	if s.created > 0 {
		return s.created
	}
	return time.Now().Unix()
}

// itemID 生成输出项 id：{response_id}_{kind}_0（reasoning/message 各至多一项）。
func (s *streamState) itemID(kind string) string {
	switch kind {
	case itemTypeReasoning:
		return s.responseID() + "_reasoning_0"
	default:
		return s.responseID() + "_msg_0"
	}
}

func (t *toolState) itemID() string {
	return t.callID()
}

// callID 工具调用 id：优先上游 call id，缺失时用 {response_id}_call_{index} 兜底
// （Responses 的 item id 与 call_id 同值，见官方 function_call 输出项）。
func (t *toolState) callID() string {
	if t.id != "" {
		return t.id
	}
	return fmt.Sprintf("call_%d", t.index)
}

// indexByOutput 由 output_index 反查工具项（closeOpen 只持有 output_index）。
func indexByOutput(order []int, tools map[int]*toolState, outputIdx int) int {
	for _, idx := range order {
		if t := tools[idx]; t != nil && t.outputIdx == outputIdx {
			return idx
		}
	}
	return -1
}

// usageObject 把上游 chat usage 映射为 Responses usage。
// 上游字段在不同模型上并不统一（prompt_tokens/cache_read_input_tokens 并存），
// 因此逐字段兜底取值，取不到就不写（不编造）。
func (s *streamState) usageObject() map[string]any {
	if s.usage == nil {
		return nil
	}
	u := s.usage
	input := intField(u, "prompt_tokens", "input_tokens")
	if input == 0 {
		input = intField(u, "prompt_cache_miss_tokens") + intField(u, "prompt_cache_hit_tokens")
	}
	output := intField(u, "completion_tokens", "output_tokens")
	reasoning := intField(u, "completion_thinking_tokens")
	if d, ok := u["completion_tokens_details"].(map[string]any); ok {
		if v := intField(d, "reasoning_tokens"); v > 0 {
			reasoning = v
		}
	}
	cached := intField(u, "prompt_cache_hit_tokens", "cache_read_input_tokens", "cached_tokens")
	if d, ok := u["prompt_tokens_details"].(map[string]any); ok {
		if v := intField(d, "cached_tokens"); v > 0 {
			cached = v
		}
	}
	total := intField(u, "total_tokens")
	if total == 0 {
		total = input + output
	}
	out := map[string]any{
		"input_tokens":  input,
		"output_tokens": output,
		"total_tokens":  total,
	}
	if cached > 0 {
		out["input_tokens_details"] = map[string]any{"cached_tokens": cached}
	}
	if reasoning > 0 {
		out["output_tokens_details"] = map[string]any{"reasoning_tokens": reasoning}
	}
	return out
}

// ---------- 输出项构造（流式与非流式共用） ----------

func reasoningItem(id, text, status string) map[string]any {
	return map[string]any{
		"type":   itemTypeReasoning,
		"id":     id,
		"status": status,
		"summary": []any{
			map[string]any{"type": "summary_text", "text": text},
		},
	}
}

func messageItem(id, text, status string) map[string]any {
	return map[string]any{
		"type":   itemTypeMessage,
		"id":     id,
		"status": status,
		"role":   "assistant",
		"content": []any{
			map[string]any{"type": "output_text", "text": text, "annotations": []any{}},
		},
	}
}

func functionCallItem(id, callID, name, args, status string) map[string]any {
	return map[string]any{
		"type":      itemTypeFunctionCall,
		"id":        id,
		"status":    status,
		"call_id":   callID,
		"name":      name,
		"arguments": args,
	}
}

// ---------- 非流式：聚合结果 → Responses 对象 ----------

// FromChatCompletion 把上游聚合的 chat completion 转成 Responses 对象。
// meta 提供客户端请求的模型名（上游未回 model 时兜底）。
func FromChatCompletion(resp map[string]any, meta Meta) map[string]any {
	id := str(resp["id"])
	if id == "" {
		id = fmt.Sprintf("resp_%d", time.Now().UnixNano())
	}
	model := str(resp["model"])
	if model == "" {
		model = meta.Model
	}
	created := int64(0)
	if v, ok := resp["created"].(float64); ok {
		created = int64(v)
	}
	if created == 0 {
		created = time.Now().Unix()
	}

	status := "completed"
	var incomplete map[string]any
	finish := ""
	var message map[string]any
	if choices, ok := resp["choices"].([]any); ok && len(choices) > 0 {
		if c, ok := choices[0].(map[string]any); ok {
			finish = str(c["finish_reason"])
			message, _ = c["message"].(map[string]any)
		}
	}
	switch finish {
	case "length":
		status = "incomplete"
		incomplete = map[string]any{"reason": "max_output_tokens"}
	case "content_filter":
		status = "incomplete"
		incomplete = map[string]any{"reason": "content_filter"}
	}

	output := []any{}
	if message != nil {
		if think := str(message["reasoning_content"]); think != "" {
			output = append(output, reasoningItem(id+"_reasoning_0", think, status))
		}
		if text := messageText(message["content"]); text != "" {
			output = append(output, messageItem(id+"_msg_0", text, status))
		}
		output = append(output, toolCallItems(message["tool_calls"], id, status)...)
	}

	usage := usageFromMap(resp["usage"])

	out := map[string]any{
		"id":                   id,
		"object":               "response",
		"created_at":           created,
		"status":               status,
		"model":                model,
		"output":               output,
		"usage":                usage,
		"error":                nil,
		"incomplete_details":   incomplete,
		"instructions":         nil,
		"max_output_tokens":    0,
		"parallel_tool_calls":  false,
		"previous_response_id": nil,
		"reasoning":            nil,
		"store":                false,
		"temperature":          0,
		"tool_choice":          nil,
		"tools":                nil,
		"top_p":                0,
		"truncation":           nil,
		"user":                 nil,
		"metadata":             nil,
	}
	return out
}

// messageText 取 assistant 文本（content 可为字符串、[]any parts 或
// []map[string]any parts——Aggregate 走 []any，JSON 解码走 []any，两者都要吃）。
func messageText(content any) string {
	switch v := content.(type) {
	case string:
		return v
	case []any:
		return concatTextParts(v)
	case []map[string]any:
		parts := make([]any, 0, len(v))
		for _, p := range v {
			parts = append(parts, p)
		}
		return concatTextParts(parts)
	default:
		return ""
	}
}

// concatTextParts 拼接 parts 里的 text 片段。
func concatTextParts(parts []any) string {
	var b strings.Builder
	for _, raw := range parts {
		if p, ok := raw.(map[string]any); ok && str(p["type"]) == "text" {
			b.WriteString(str(p["text"]))
		}
	}
	return b.String()
}

// toolCallItems 把 chat 的 tool_calls 转成 function_call 输出项。
//
// 入参可能是两种具体类型（不能只断言 []any）：
//   - upstream.Aggregate 直接构造的 []map[string]any（进程内原生类型，非流式路径）
//   - JSON 解码得到的 []any（上游原文路径）
//
// 只支持前者会把非流式工具调用静默丢掉（线上会表现为“模型没调工具”）。
func toolCallItems(raw any, responseID, status string) []any {
	var list []any
	switch v := raw.(type) {
	case nil:
		return nil
	case []any:
		list = v
	case []map[string]any:
		list = make([]any, 0, len(v))
		for _, m := range v {
			list = append(list, m)
		}
	default:
		return nil
	}
	out := make([]any, 0, len(list))
	for i, traw := range list {
		tc, ok := traw.(map[string]any)
		if !ok {
			continue
		}
		callID := str(tc["id"])
		if callID == "" {
			callID = fmt.Sprintf("%s_call_%d", responseID, i)
		}
		name, args := "", ""
		if fn, ok := tc["function"].(map[string]any); ok {
			name = str(fn["name"])
			args = str(fn["arguments"])
		}
		out = append(out, functionCallItem(callID, callID, name, args, status))
	}
	return out
}

// usageFromMap 非流式 usage 映射（与流式同口径）。
func usageFromMap(raw any) map[string]any {
	u, ok := raw.(map[string]any)
	if !ok || u == nil {
		return nil
	}
	st := &streamState{usage: u}
	return st.usageObject()
}

// intField 依次尝试多个键名取整数（兼容上游同义字段并存）。
func intField(m map[string]any, keys ...string) int {
	for _, k := range keys {
		switch v := m[k].(type) {
		case float64:
			if v != 0 {
				return int(v)
			}
		case int:
			if v != 0 {
				return v
			}
		case int64:
			if v != 0 {
				return int(v)
			}
		}
	}
	return 0
}

// responseEnvelope 把「response 对象」包进事件的 response 字段。
//
// 官方事件形态是 {"type":...,"sequence_number":N,"response":{...}}——response 对象
// 必须嵌套在 response 键下，而不是把其字段平铺到事件顶层（客户端按
// event.response.id / event.response.status 取值，平铺会导致解析不到）。
func responseEnvelope(s *streamState, eventType string, response map[string]any) map[string]any {
	return s.envelope(eventType, map[string]any{"response": response})
}
