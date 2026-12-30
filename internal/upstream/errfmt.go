package upstream

import (
	"encoding/json"
	"strconv"
	"strings"
)

// maxErrorMessageRunes 错误 message 的最大字符数。上游 WAF/网关偶发返回整页 HTML，
// 直接塞进 error.message 会让客户端日志爆掉；按 rune 截断（不切坏 UTF-8）。
const maxErrorMessageRunes = 512

// errorEnvelope 上游错误信封的扁平化视图。上游存在两种形状：
//
//	{"code":6004,"msg":"…","requestId":"…","displayMsg":{"en":"…","zh":"…"}}
//	{"error":{"data":{"code":11140,"msg":"…"}}}
//
// 两种都要能取到 message / requestId，供网关构造标准 OpenAI error 对象。
type errorEnvelope struct {
	Code      string
	Msg       string
	Message   string
	RequestID string
	DisplayZh string
	DisplayEn string
}

// parseErrorEnvelope 递归提取错误信封字段（最多 4 层，覆盖 error/data 嵌套）。
func parseErrorEnvelope(body string) errorEnvelope {
	var env errorEnvelope
	var root any
	if err := json.Unmarshal([]byte(body), &root); err != nil {
		return env
	}
	var walk func(any, int)
	walk = func(node any, depth int) {
		if depth > 4 {
			return
		}
		m, ok := node.(map[string]any)
		if !ok {
			return
		}
		if env.Msg == "" {
			if s, ok := m["msg"].(string); ok {
				env.Msg = strings.TrimSpace(s)
			}
		}
		if env.Message == "" {
			if s, ok := m["message"].(string); ok {
				env.Message = strings.TrimSpace(s)
			}
		}
		if env.RequestID == "" {
			if s, ok := m["requestId"].(string); ok {
				env.RequestID = strings.TrimSpace(s)
			}
		}
		if env.Code == "" {
			switch c := m["code"].(type) {
			case string:
				env.Code = strings.TrimSpace(c)
			case float64:
				if c != 0 {
					env.Code = strconv.FormatInt(int64(c), 10)
				}
			}
		}
		if dm, ok := m["displayMsg"].(map[string]any); ok {
			if env.DisplayZh == "" {
				if s, ok := dm["zh"].(string); ok {
					env.DisplayZh = strings.TrimSpace(s)
				}
			}
			if env.DisplayEn == "" {
				if s, ok := dm["en"].(string); ok {
					env.DisplayEn = strings.TrimSpace(s)
				}
			}
		}
		for _, key := range []string{"error", "data"} {
			if child, ok := m[key]; ok {
				walk(child, depth+1)
			}
		}
	}
	walk(root, 0)
	return env
}

// ErrorMessage 从上游错误 body 提取可直接回给客户端的纯文本 message：
// msg → displayMsg.zh → displayMsg.en → error.message → 原文兜底。
// 非 JSON body（WAF HTML / 纯文本）按原文截断返回。
//
// 网关错误响应必须携带标准 OpenAI error 对象；早期实现把整段上游 JSON 塞进
// error.message（字符串里再套 JSON），new-api 等下游解析器无法提取错误语义，
// 只会记成 bad_response_status_code。这里改为提取纯文本，原文中的 code/requestId
// 由 X-Upstream-Code / X-Upstream-Request-Id 头保留，便于排查。
func ErrorMessage(body string) string {
	env := parseErrorEnvelope(body)
	for _, s := range []string{env.Msg, env.DisplayZh, env.DisplayEn, env.Message} {
		if s != "" {
			return truncateRunes(s)
		}
	}
	return truncateRunes(strings.TrimSpace(body))
}

// ErrorCode 提取上游业务 code（字符串形式；0/缺失返回空串）。
func ErrorCode(body string) string {
	return parseErrorEnvelope(body).Code
}

// ErrorRequestID 提取上游 requestId（可能为空）。
func ErrorRequestID(body string) string {
	return parseErrorEnvelope(body).RequestID
}

// accountRestrictedMarkers 上游 11140 明确表示「账号被风控/封禁」的文案。
// 11140 同时承载内容安全审核语义，后者不含这些标记，不能按封号处理。
var accountRestrictedMarkers = []string{
	"has been restricted",
	"account restricted",
	"account has been restricted",
	"restricted due to unusual activity",
	"unusual activity",
	"account is restricted",
	"账号已被限制",
	"账号被限制",
	"账号受限",
	"账号存在异常",
	"账户已被限制",
	"账户被限制",
	"账户受限",
	"账户存在异常",
}

// IsAccountRestricted 报告 11140 响应是否明确指向账号风控（而非内容审核）。
func IsAccountRestricted(body string) bool {
	lower := strings.ToLower(body)
	for _, m := range accountRestrictedMarkers {
		if strings.Contains(lower, strings.ToLower(m)) {
			return true
		}
	}
	return false
}

// AccountRestrictedMessage 账号风控场景的客户端文案：优先上行给的 displayMsg
// （中文优先），其次 msg，最后固定英文兜底。确保调用方能明确知道
// 「账号已风控，请换号或换渠道」。
func AccountRestrictedMessage(body string) string {
	env := parseErrorEnvelope(body)
	for _, s := range []string{env.DisplayZh, env.DisplayEn, env.Msg, env.Message} {
		if s != "" {
			return truncateRunes(s)
		}
	}
	return "upstream account restricted; please switch account or channel"
}

func truncateRunes(s string) string {
	r := []rune(s)
	if len(r) <= maxErrorMessageRunes {
		return s
	}
	return string(r[:maxErrorMessageRunes]) + "…"
}
