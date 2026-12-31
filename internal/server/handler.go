// Package server 暴露 OpenAI 兼容 HTTP 接口，内部驱动 pool 挑号 + upstream 转发。
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"workbuddy2api/internal/auth"
	"workbuddy2api/internal/logfmt"
	"workbuddy2api/internal/pool"
	"workbuddy2api/internal/prompt"
	"workbuddy2api/internal/session"
	"workbuddy2api/internal/upstream"
)

// Config handler 依赖。
type Config struct {
	Pool      *pool.Pool
	Upstream  *upstream.Client
	APIKey    string // 空 = 不鉴权
	MaxRotate int    // 单请求最多换号次数，默认 3
	// MaxBodyBytes 聊天请求体大小上限；<=0 兜底 8<<20（8MB）。
	// 超限直接 413 request_body_too_large（不再静默截断喂给上游，issue #41）。
	MaxBodyBytes int64
	// Session 会话粘性路由器（可选；nil = 关闭粘性，纯 Pick 轮换）。
	Session *session.Router
	// StickyCount 返回当前粘性会话绑定数（供 /status）；nil 时报告 0。
	StickyCount func() int
	// RedisMode 观测字段（"upstash" / "noop"），供 /status 透出。
	RedisMode    string
	SoftCooldown time.Duration // 429/限流文案软冷却基数，默认 600s（连续触发指数退避，封顶 soft_rate_max）
	RefreshSkew  time.Duration // token 提前刷新窗口，默认 10m

	// PromptMode "passthrough"（默认，透传客户端原始 system）/ "custom"（网关替换）。
	PromptMode string
	// PromptText custom 模式下注入的系统提示词文本（来自 config.PromptText）。
	PromptText string

	// DegradeTTL 降级持续时长（prompt.degrade_ttl，缺陷修复 2026-10-25）：
	// 旧版固定到次日 00:00 CST，一次误判让全实例所有租户的 system 静默失效一整天。
	// 新版默认 30m；<=0 回落默认。DegradeDisabled=true 时机制整体关闭。
	DegradeTTL time.Duration
	// DegradeDisabled prompt.degrade_disabled：true 时内容拦截不再触发降级重试，
	// 直接走既有错误分支回客户端（逃生门：多租户网关可完全关闭该机制）。
	DegradeDisabled bool

	// GlobalEnabled global realm 路由开关（config global.enabled，缺省 true）。
	// handler 侧第三道闸（与 main 注入 auth 开关、upstream.GlobalEnabled 呼应）：
	// false（显式逃生门）时即便 auth realm=global 也不提供 global: 模型名
	// （modelList 不列 global 名单）。
	GlobalEnabled bool
}

// notFoundCooldown 上游 404 的固定短冷却时长。
// 与 SoftCooldown 分流的原因：404 是上游**偶发**路径缺失，不是"本账号在限流"，
// 若共用 soft_rate（600s 起 + 指数升级），一次偶发 404 会把好账号罚 10 分钟并逐次加倍。
// 故固定 60s 防雪崩即可，不随 soft_rate 配置、也不参与软退避指数。
const notFoundCooldown = 60 * time.Second

// accountRestrictedCooldown 11140 明确账号风控（displayMsg「restricted due to
// unusual activity」/「账号已被限制」）的冷却时长。与内容审核共用的 11140 不同，
// 这类响应是上游确认的封禁信号，短冷却救不活，必须把号从轮转里摘除：
// 6h 硬冷却既避免同一账号被连续命中，又给上游风控留出可能的自动解除窗口。
const accountRestrictedCooldown = 6 * time.Hour

// wafCooldownBase WAF 403 软冷却基数（任务书 P0-1 建议 60s 起；抖动 ±25% 后落
// [45s,75s]，实际进入 CooldownSoftRate 后再按 softStreak 指数、封顶 soft_rate_max）。
// 与 SoftCooldown 分流的原因：WAF 403 是 IP/指纹维频控（WAF 403 报告 §6），信号比
// 429「账号级限流」轻（账号本身健康、直连 200 实证），但比 404 重（带粘性会连环）；
// 60s 级的快速避让已足够让频控窗口滑过，指数升级由 CooldownSoftRate 既有机制接管。
// 抖动复用 backoff.go jitterDur（单一来源，不重复造轮子）。
const wafCooldownBase = 60 * time.Second

// modelBusyCooldown 14003「模型繁忙」的模型级软冷却基数（抖动 ±25% 后落 [45s,75s]，
// 再由 CooldownModelSoftRate 封顶 soft_rate_max）。
// 与 SoftCooldown 分流的原因：14003 是模型/供应商层**瞬时**拥塞（线上实测 65 次中
// 44 次同账号 60s 内又成功），不是账号级配额；用 600s 会把 glm 容量在 20 个账号间
// 迅速抽干。60s 级快速避让即可让拥塞窗口滑过。抖动复用 backoff.go jitterDur（单一来源）。
const modelBusyCooldown = 60 * time.Second

// ServiceName 网关身份标识。经 /healthz 响应体 service 字段与 X-Service 头同时透出：
// 宿主（如 workbuddy-switch 托管网关子进程）探测同端口的旧服务/其他服务时，对方即使
// 返回 2xx 也不带本标识，宿主据此可识别"假成功"。
const ServiceName = "workbuddy2api"

// Handler 主路由。
type Handler struct {
	cfg     Config
	mux     *http.ServeMux
	degrade *degradeGate
	// wafIP WAF IP 级拦截状态机（fail-fast，wafip.go）：短窗多号 WAF 403 →
	// 激活期轮转遇 WAF 403 直接终止（不放大请求量）。进程内状态、重启清零。
	wafIP wafIPGate
	// illegalContent 11140 内容驱动判定状态机（illegalcontent.go）：短窗多号命中
	// 11140 → 判为内容审核驱动（而非账号封禁），撤销误记的封禁进度并停止累计。
	// 进程内状态、重启清零。
	illegalContent illegalContentGate
	// queueBusy 上游排队拥堵短闸（queuebusy.go）：6020/6021/6022 是**全局**容量
	// 饱和，不罚账号，改由进程级短闸统一退避，避免一次拥堵把整池逐个罚下。
	// 进程内状态、重启清零。
	queueBusy queueBusyGate
}

// NewHandler 构建 handler。
func NewHandler(cfg Config) *Handler {
	if cfg.MaxRotate <= 0 {
		cfg.MaxRotate = 3
	}
	if cfg.SoftCooldown <= 0 {
		cfg.SoftCooldown = 600 * time.Second // 软限流基数（连续触发按指数退避放大）
	}
	if cfg.RefreshSkew <= 0 {
		cfg.RefreshSkew = 10 * time.Minute
	}
	if cfg.DegradeTTL <= 0 {
		cfg.DegradeTTL = defaultDegradeTTL // 30m；旧版到次日 00:00 的影响窗口已压缩
	}
	// 降级门：TTL 化 + 可禁用（缺陷修复 2026-10-25）。指针而非值内嵌，
	// 让 NewDegradeGate 统一持有 disabled 状态。
	degrade := NewDegradeGate(cfg.DegradeDisabled, cfg.DegradeTTL)
	if cfg.PromptMode == "" {
		cfg.PromptMode = "passthrough" // 缺省 passthrough：透传客户端原始 system
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 8 << 20 // 请求体上限兜底 8MB
	}
	// 注意：Handler 必须在上面所有 cfg 默认值补完之后再构造——cs 是值拷贝，
	// 提前构造会把未补默认的零值（MaxBodyBytes=0 → 所有请求 413）带进 handler。
	h := &Handler{cfg: cfg, degrade: degrade}
	h.mux = http.NewServeMux()
	h.mux.HandleFunc("POST /v1/chat/completions", h.withAuth(h.chatCompletions))
	// Responses API（Codex CLI 等）：入站 Responses 请求体在 relay 内转换为 chat
	// 请求体后复用完全相同的选号/轮转/记账/上游链路（见 responses.go）。
	h.mux.HandleFunc("POST /v1/responses", h.withAuth(h.responses))
	// 对话压缩：兼容老版本客户端（Remote v1 协议）的非流式端点，新版本 Codex 走
	// 本地压缩不会调它（见 responses.go 的说明）。
	h.mux.HandleFunc("POST /v1/responses/compact", h.withAuth(h.responsesCompact))
	h.mux.HandleFunc("GET /v1/models", h.withAuth(h.models))
	h.mux.HandleFunc("GET /status", h.withAuth(h.status))
	h.mux.HandleFunc("GET /healthz", h.healthz)
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

func (h *Handler) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if h.cfg.APIKey != "" {
			authz := r.Header.Get("Authorization")
			// 常量时间比较（发现 7）：!= 短路时序随前缀长度变化，公网暴露下
			// 理论上可逐字节探测 key 前缀；ConstantTimeCompare 消除该信号。
			provided := strings.TrimPrefix(authz, "Bearer ")
			if !strings.HasPrefix(authz, "Bearer ") ||
				subtle.ConstantTimeCompare([]byte(provided), []byte(h.cfg.APIKey)) != 1 {
				writeOpenAIError(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "missing or invalid API key")
				return
			}
		}
		next(w, r)
	}
}

func (h *Handler) healthz(w http.ResponseWriter, r *http.Request) {
	total, healthy, _, _, _ := h.cfg.Pool.CountsDetailed()
	// 用 ServableNow 判定：healthy>0 但全占满在途时 chat 会 503，探活必须同口径，
	// 否则负载均衡器会把流量持续打进无法受理的实例。
	status := http.StatusOK
	if !h.cfg.Pool.ServableNow() {
		status = http.StatusServiceUnavailable
	}
	// realm_servable 域可服务维度：不改判活语义（存在性探活保持不变），
	// 只新增 CN/global 各自可达性供双域部署运维观察（任一域不可用单独告警）。
	realmServable := map[string]bool{
		"cn":     h.cfg.Pool.ServableForRealm("cn"),
		"global": h.cfg.Pool.ServableForRealm("global"),
	}
	// 恒无鉴权（负载均衡/编排探活只需 2xx/503 语义），身份靠 service 字段 + X-Service 头双保险。
	w.Header().Set("X-Service", ServiceName)
	writeJSON(w, status, map[string]any{
		"healthy":        healthy,
		"total":          total,
		"service":        ServiceName,
		"realm_servable": realmServable,
	})
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	total, healthy, cooling, disabled, inFlightFull := h.cfg.Pool.CountsDetailed()
	sticky := 0
	if h.cfg.StickyCount != nil {
		sticky = h.cfg.StickyCount()
	}
	redisMode := h.cfg.RedisMode
	if redisMode == "" {
		redisMode = "noop"
	}
	// realm_totals 按域分组的计数汇总（双 realm 并存时运维一眼看到各域可用性）：
	// 只新增字段，既有 total/healthy/cooling/disabled/in_flight_full 汇总键不变（零回归）。
	// degrade 降级状态（缺陷修复 2026-10-25）：旧版无对外可见性，运维只能翻日志。
	writeJSON(w, http.StatusOK, map[string]any{
		"accounts":       h.cfg.Pool.List(),
		"total":          total,
		"healthy":        healthy,
		"cooling":        cooling,
		"disabled":       disabled,
		"in_flight_full": inFlightFull,
		"realm_totals": map[string]map[string]int{
			"cn":     countsMapFrom(h.cfg.Pool.CountsDetailedForRealm("cn")),
			"global": countsMapFrom(h.cfg.Pool.CountsDetailedForRealm("global")),
		},
		"sticky_sessions": sticky,
		"redis_mode":      redisMode,
		"degrade":         h.degradeStatus(),
		// queue_busy 上游排队拥堵短闸（6020/6021/6022，见 queuebusy.go）：
		// 这是**全局**状态而非账号状态，故与 degrade 并列放在顶层，不进 accounts。
		"queue_busy": h.queueBusy.snapshot(),
	})
}

// degradeStatus 降级门状态快照（/status degrade 字段）。
// active=是否处于降级期；until=截止时刻（RFC3339，未激活为空）；
// disabled=机制是否被配置关闭；ttl=单次触发持续时长。
func (h *Handler) degradeStatus() map[string]any {
	st := map[string]any{
		"active":   h.degrade.Active(),
		"disabled": h.degrade.Disabled(),
		"ttl":      h.cfg.DegradeTTL.String(),
	}
	if u := h.degrade.Until(); !u.IsZero() {
		st["until"] = u.Format(time.RFC3339)
	}
	return st
}

// countsMapFrom 把 CountsDetailed 五元组编码为 /status realm_totals 的字段对象。
func countsMapFrom(total, healthy, cooling, disabled, inFlightFull int) map[string]int {
	return map[string]int{
		"total":          total,
		"healthy":        healthy,
		"cooling":        cooling,
		"disabled":       disabled,
		"in_flight_full": inFlightFull,
	}
}

// dynamicModelsCache 动态模型缓存。
var dynamicModelsCache struct {
	sync.RWMutex
	ids      []upstream.ModelInfo
	fetched  time.Time // 最近一次成功拉取时间
	lastFail time.Time // 最近一次拉取失败时间（负缓存）
}

const (
	dynamicModelsTTL        = time.Hour
	modelsFetchFailCooldown = 5 * time.Minute
)

// models 返回模型列表：纯动态（缓存 1h），失败/无号返回空列表（无静态兜底）。
func (h *Handler) models(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   h.modelList(),
	})
}

// globalModels 国际版（global realm）模型名名单（PLAN §7.2 附录 21 名）——已删。
// 纯动态化后 handler 不再持有任何静态名单：无 global 账号 / 探测失败 → 空列表。

// fmtCreditsPrefix 从上游 credits 原文提取倍率并格式化为 "[x0.05 credit]"。
// 上游格式不统一："x0.05 credits" / "x0.29" / "x0.00 credits" 等，
// 统一提取 x数字 部分，去 "credits" 后缀。
func fmtCreditsPrefix(raw string) string {
	s := strings.TrimSpace(raw)
	// 去掉 "credits" 后缀
	s = strings.TrimSuffix(s, "credits")
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	return "[" + s + " credit]"
}

// applyModelInfoFields 把上游模型对象全字段（ModelInfo）按「空值省略」写出规则
// 合入 /v1/models 条目：name/description/credits/tags/vendor/能力旗标/
// max_allowed_size/reasoning_effort/reasoning_summary。CN 动态分支与 global
// 探测命中分支共用（两域模型对象同构），保证输出字段集一致。
// 不覆盖 id/object/created/owned_by 及调用方先前写好的基础字段；上游未下发的
// 字段（零值）整体省略——不编造。
func applyModelInfoFields(entry map[string]any, mi upstream.ModelInfo) map[string]any {
	if mi.Name != "" {
		entry["name"] = mi.Name
	}
	if mi.Description != "" {
		// 积分倍率前缀：从 "x0.05 credits" / "x0.29" 等格式提取纯数字，
		// 统一为 "[x0.05 credit]" 前缀拼入 description，方便下游面板直接展示。
		if mi.Credits != "" {
			entry["description"] = fmtCreditsPrefix(mi.Credits) + " " + mi.Description
		} else {
			entry["description"] = mi.Description // descriptionZh 中文描述
		}
	}
	if mi.Credits != "" {
		entry["credits"] = mi.Credits // 积分倍率原文（如 "x0.05"），仅展示
	}
	if len(mi.Tags) > 0 {
		entry["tags"] = mi.Tags
	}
	if mi.Vendor != "" {
		entry["vendor"] = mi.Vendor
	}
	if mi.IsDefault {
		entry["is_default"] = true
	}
	if mi.SupportsImages {
		entry["supports_images"] = true // 多模态能力透出
	}
	if mi.SupportsReasoning {
		entry["supports_reasoning"] = true
	}
	if mi.SupportsToolCall {
		entry["supports_tool_call"] = true
	}
	if mi.OnlyReasoning {
		entry["only_reasoning"] = true
	}
	if mi.MaxAllowedSize > 0 {
		entry["max_allowed_size"] = mi.MaxAllowedSize
	}
	if mi.ReasoningEffort != "" {
		entry["reasoning_effort"] = mi.ReasoningEffort
	}
	if mi.ReasoningSummary != "" {
		entry["reasoning_summary"] = mi.ReasoningSummary
	}
	return entry
}

// modelList 动态获取模型列表并包装成 OpenAI 格式（含 context_length）。
// CN 模型输出统一加 "cn:" 前缀（gateway 路由协议，与 resolveModel 对称）。
// 纯动态：动态拉取失败/无号 → 该域空列表，无静态兜底；
// global.enabled=false（显式逃生门）时只列 CN（global 名单不出现）。
func (h *Handler) modelList() []map[string]any {
	out := make([]map[string]any, 0)
	for _, mi := range h.fetchDynamicModels() {
		entry := map[string]any{
			"id":       "cn:" + mi.ID,
			"object":   "model",
			"created":  1753600000,
			"owned_by": "workbuddy",
		}
		// context_length / max_output_tokens 四级查找（upstream.context_catalog +
		// model_catalog）：上游动态值（maxInputTokens/maxOutputTokens）权威 → 静态
		// 种子表 → model.json 本地缓存 → models.dev 按需拉取（异步不阻塞本次响应，
		// 拉到后写 model.json 供下次命中）→ 1M 兜底 / max_output_tokens 省略。
		// 上游零值不再透出假 131072（误导 Codex/ZCode 等按 context_length 提前
		// 截断、白白丢上下文）。
		entry["context_length"] = upstream.ContextWindowListingV4(mi.ID, mi.ContextWindow, h.cfg.Upstream.HTTP)
		if mo, ok := upstream.MaxOutputTokensListingV4(mi.ID, mi.MaxTokens, h.cfg.Upstream.HTTP); ok {
			entry["max_output_tokens"] = mo
		}
		// 上游模型对象全字段透出（name/描述/标签/倍率/能力旗标等，空值省略）。
		entry = applyModelInfoFields(entry, mi)
		// P0：effort 能力透出——远端 supportedEfforts 权威，缺失落到 CN 静态兜底表
		// （issue #84 客户端可发现档位，不再盲传）。无档位→省略字段（非空数组）。
		if efforts, def := upstream.EffortListing("cn", mi.ID, mi.Efforts, mi.DefaultEffort); efforts != nil {
			entry["reasoning_supported_efforts"] = efforts
			if def != "" {
				entry["reasoning_default_effort"] = def
			}
		}
		out = append(out, entry)
	}
	// global 模型名单：仅 GlobalEnabled=true 时列出（逃生门）。
	// 名单 = 探测结果（fetchGlobalModels 纯动态，失败/无号 → 空）；无 global 账号时
	// 空名单且零上游调用。
	if h.cfg.GlobalEnabled {
		// global 域 effort 能力三级查找：探测下发桶（权威）→ 静态兜底表 → 省略。
		// 先 fetchGlobalModels（内部探测并落 effort 桶），再按 id 取快照。
		globalIDs, globalAccount := h.fetchGlobalModels()
		// 探测对象形态的全字段条目（与 fetchGlobalModels 共享同一次探测缓存）：
		// 命中 id 才透出富字段；窄表/失败 → nil，按裸 ID 条目输出（不编造字段）。
		// globalAccount 为 nil（无 global 号）时返回 nil，跳过富字段映射。
		globalInfos := map[string]upstream.ModelInfo{}
		for _, mi := range h.cfg.Upstream.FetchGlobalModelInfos(globalAccount) {
			globalInfos[mi.ID] = mi
		}
		globalEfforts, globalDefaults := h.cfg.Upstream.GlobalEffortSnapshot()
		for _, id := range globalIDs {
			entry := map[string]any{
				"id":       "global:" + id,
				"object":   "model",
				"created":  1753600000,
				"owned_by": "workbuddy",
			}
			// context_length / max_output_tokens 四级查找（upstream.model_catalog，
			// 与 CN 动态分支同口径）：探测富条目真实值权威 → 静态种子表 →
			// model.json 缓存 → models.dev 按需拉取（异步）→ 1M 兜底/省略。
			// 裸 ID 条目（窄表探测）也经种子表补齐，不再裸 131072。
			var remoteCtx, remoteOut int64
			if mi, ok := globalInfos[id]; ok {
				entry = applyModelInfoFields(entry, mi)
				remoteCtx, remoteOut = mi.ContextWindow, mi.MaxTokens
			}
			entry["context_length"] = upstream.ContextWindowListingV4(id, remoteCtx, h.cfg.Upstream.HTTP)
			if mo, ok := upstream.MaxOutputTokensListingV4(id, remoteOut, h.cfg.Upstream.HTTP); ok {
				entry["max_output_tokens"] = mo
			}
			if efforts, def := upstream.EffortListing("global", id, globalEfforts[id], globalDefaults[id]); efforts != nil {
				entry["reasoning_supported_efforts"] = efforts
				if def != "" {
					entry["reasoning_default_effort"] = def
				}
			}
			out = append(out, entry)
		}
	}
	return out
}

// fetchGlobalModels 返回 global 模型名单（纯动态探测结果）及被探测账号。
// 与 fetchDynamicModels（CN 侧）同语义不同归位：缓存/失败回落封在 upstream.FetchGlobalModels
// （内部 1h + 5min 负缓存）。本方法只负责"何时探测"：
//   - 池中无 global 账号 → 空名单 + nil 账号（不发起上游调用）；
//   - 有 global 账号 → 单账号 Pick（global 域谓词），交 upstream 探测。
//
// 返回的 acct 供调用方在同一账号上取富 ModelInfo（FetchGlobalModelInfos 与
// FetchGlobalModels 共享缓存，不会触发第二次上游探测）。
// GlobalEnabled=false 时 modelList 已不进入本分支（逃生门在调用方 gate）。
func (h *Handler) fetchGlobalModels() ([]string, *auth.Auth) {
	acct := h.cfg.Pool.PickExcludingForRealm(nil, "", "global")
	if acct == nil {
		return nil, nil
	}
	return h.cfg.Upstream.FetchGlobalModels(acct), acct
}

// rewriteModel 把 outbound chat body 的 model 字段替换为 bare（保留其余字段原样）。
// 仅当 bare != 原 model 时由 chatCompletions 调用；body 不可解析时原样返回（不二次错误化）。
func rewriteModel(body []byte, bare string) []byte {
	if len(body) == 0 || bare == "" {
		return body
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return body
	}
	if cur, ok := obj["model"].(string); !ok || cur == bare {
		return body
	}
	obj["model"] = bare
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}

// fetchDynamicModels 从池中任一健康 CN 账号拉模型列表（含 contextWindow/maxTokens），缓存 1h。
// 拉取失败记录时间戳进入 5min 负缓存，冷却期内直接返回 nil（纯动态，无静态表兜底），
// 避免反复打上游。
// 只从 CN realm 账号拉取（PickExcludingForRealm(nil,"","cn")）：全局账号的模型列表
// 未必与 CN 一致，动态模型表只服务 CN 前缀（global 走独立探测）。
func (h *Handler) fetchDynamicModels() []upstream.ModelInfo {
	dynamicModelsCache.RLock()
	if len(dynamicModelsCache.ids) > 0 && time.Since(dynamicModelsCache.fetched) < dynamicModelsTTL {
		out := dynamicModelsCache.ids
		dynamicModelsCache.RUnlock()
		return out
	}
	// 失败负缓存：冷却期内不再请求上游。
	if !dynamicModelsCache.lastFail.IsZero() && time.Since(dynamicModelsCache.lastFail) < modelsFetchFailCooldown {
		dynamicModelsCache.RUnlock()
		return nil
	}
	dynamicModelsCache.RUnlock()

	acct := h.cfg.Pool.PickExcludingForRealm(nil, "", "cn")
	if acct == nil {
		return nil
	}
	infos, err := h.cfg.Upstream.FetchModels(acct)
	if err != nil || len(infos) == 0 {
		// 拉取失败只进负缓存（5min lastFail），不 NoteError（P1-6/发现 6）：
		// NoteError 喂的是 chat 熔断器，models 端点偶发 5xx 跨界惩罚 chat 通道
		// 健康的账号；models 拉取失败 ≠ 账号 chat 不可用。
		dynamicModelsCache.Lock()
		dynamicModelsCache.lastFail = time.Now()
		dynamicModelsCache.Unlock()
		return nil
	}
	dynamicModelsCache.Lock()
	dynamicModelsCache.ids = infos
	dynamicModelsCache.fetched = time.Now()
	dynamicModelsCache.lastFail = time.Time{} // 成功则清空负缓存
	dynamicModelsCache.Unlock()
	return infos
}

// relayOutcome 描述「成功路径」如何把上游 chat 结果输出成客户端协议。
//
// 设计要点：chat 与 responses 两个协议共用**完全相同**的入站校验、选号、轮转、
// 粘性、降级、成本记账与上游调用逻辑，差异只有两处——出站请求体形态
// （ConvertBody）与出站响应形态（Stream/NonStream）。故把这些差异收敛成本结构，
// 由 relay 统一驱动，避免复制一份 relay 主循环（复制会让两协议的健康策略漂移）。
type relayOutcome struct {
	// ConvertBody 在读取 body 与 peek 之后改写请求体（responses → chat）。
	// nil 表示不改写（chat 原样透传）。返回 err 按客户端请求问题回 400。
	ConvertBody func(body []byte) ([]byte, error)
	// Stream 把上游 chat SSE 翻译成客户端协议写出。
	Stream func(w http.ResponseWriter, r io.Reader, meta outcomeMeta) error
	// NonStream 把上游聚合的 chat completion 转成客户端协议对象。
	NonStream func(resp map[string]any, meta outcomeMeta) any
}

// outcomeMeta 翻译层构造响应头所需上下文（peek 阶段已知，故随调用传入）。
type outcomeMeta struct {
	// Model 客户端请求的模型名（含 realm 前缀原样），供响应体 model 字段兜底。
	Model string
}

// chatOutcome chat/completions 协议的出站形态：上游即 chat，两端恒等直通。
var chatOutcome = relayOutcome{
	Stream: func(w http.ResponseWriter, r io.Reader, meta outcomeMeta) error {
		return upstream.Stream(w, r)
	},
	NonStream: func(resp map[string]any, meta outcomeMeta) any {
		return resp
	},
}

// chatCompletions POST /v1/chat/completions：chat 协议的 relay 入口。
func (h *Handler) chatCompletions(w http.ResponseWriter, r *http.Request) {
	h.relay(w, r, chatOutcome)
}

// relay 是 chat 与 responses 共用的主循环。outcome 决定入站/出站协议差异。
func (h *Handler) relay(w http.ResponseWriter, r *http.Request, outcome relayOutcome) {
	// 请求体上限：LimitReader 读 limit+1 以探测"超限"（读到 limit+1 字节即已超），
	// 超限直接 413，不把截断的半截 JSON 喂给上游（issue #41：截断 body 让上游
	// unmarshal 报 unexpected EOF，网关却罚号轮空）。
	// 413 是网关侧的客户端问题，不打上游、不罚账号、不轮转。
	limit := h.cfg.MaxBodyBytes
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", "read body: "+err.Error())
		return
	}
	if int64(len(body)) > limit {
		writeOpenAIError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_body_too_large",
			fmt.Sprintf("请求体超过 %d MB 上限：请压缩内容或调大 server.max_body_mb 配置后重试", limit>>20))
		return
	}
	// 调试开关：设置 WB2A_DUMP_REQ 即把上游侧收到的原始请求体落盘，供离线二分定位指纹命中行。
	// 仅在排查上游指纹拦截时开启；不设置时零开销、不落盘。
	// 只落"大请求"（超过上限一半）：小探针（{"input":"hi"} 之类）会覆盖掉真正要看的对话请求。
	if os.Getenv("WB2A_DUMP_REQ") != "" && len(body)*2 >= int(limit) {
		if err := os.WriteFile("/app/data/last_request.json", body, 0o600); err != nil {
			log.Printf("ERR: [server] dump req: %v", err)
		}
	}
	var peek struct {
		Stream bool   `json:"stream"`
		Model  string `json:"model"`
	}
	_ = json.Unmarshal(body, &peek)

	requestedModel := peek.Model
	// bodyModel 跟踪**请求体里当前写的**模型名，供出站改写比较（见下方 rewriteModel）。
	bodyModel := requestedModel

	// realm 前缀解析（D6）：model 名可能带 "[realm:]" 前缀。剥出 realm + bareModel，
	// bareModel 用于选号/粘性/账本/出站 body 重写（前缀是网关侧路由协议，上游只认裸名）。
	// 裸名 → ("cn", 原串)，CN 现状零回归。
	realm, bareModel := resolveModel(peek.Model)

	// 请求级统计：出口即打一行表格日志（任何路径都会走到）。
	st := newChatStat(time.Now(), body, peek.Stream)
	defer st.done()

	// 入站协议 → chat 请求体（responses 专用；chat 为 nil 恒等）。
	// 位置在 peek 之后、所有下游处理之前：peek 用**原始** body（model 含 realm
	// 前缀、stream 原样），转换后的 body 已是 chat 形态，后续会话键提取
	// （session.ExtractKey/TurnKey 读 messages[]）/提示词改写/模型重写全部自然生效。
	if outcome.ConvertBody != nil {
		converted, cerr := outcome.ConvertBody(body)
		if cerr != nil {
			writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "invalid_request", cerr.Error())
			st.status = http.StatusBadRequest
			return
		}
		body = converted
	}

	tried := map[string]bool{}
	var lastErr error

	// 会话粘性：从请求体提取会话键并解析绑定号（找不到/无效则 stickyUID 为空，走普通轮换）。
	// 按模型解析：同一个会话可能换模型，绑定号若在当前模型上被 6004 限额（对其他模型
	// 仍可用），必须重分配——否则会被钉在这个号上反复失败。
	// 提取与下方会话头族的聚合键共用同一结果，故**不受粘性开关影响**：粘性未启用
	// （Session==nil）时聚合键仍应是会话级，而不是退化成轮级。
	sessKey := session.ExtractKey(body)
	stickyUID := ""
	if h.cfg.Session != nil && sessKey != "" {
		// 传给 ResolveForModel 的是**完整**模型名（peek.Model，含 realm 前缀）。
		// 粘性命中校验走 injected AvailableForModel 闭包 → 闭包内部 resolveModel 剥前缀
		// 得 realm+bare，再按 realm 过滤可用集合。若传已剥前缀的 bareModel，闭包对裸名
		// 恒剥出 realm=cn，跨 realm 粘性会话会被错误钉回 CN 集合；完整前缀才能让
		// 闭包正确过滤到 global 集合（见 cmd/server/wiring.go realmAwareAvailableForModel）。
		// 模型名也参与成本账本与选号过滤，不能用 "-" 占位污染模型键。
		if uid, ok := h.cfg.Session.ResolveForModel(sessKey, peek.Model); ok {
			stickyUID = uid
		}
	}

	// 轮级兜底聚合键：无会话键的客户端（OpenAI 兼容协议——dsh / Codex / Cherry
	// Studio 等请求体里既无 conversationId 也无 metadata）sessKey 恒空，会话头族的
	// 聚合主键此前只能逐请求新生成，agent 多轮在上游用量明细里仍是一条请求一条记录。
	// 这里按 body 里最后一条 user 消息派生轮级键（同轮内所有上游调用同键）。
	// 必须在下方 prompt.Rewrite / rewriteModel 之前取——改写会动 messages 内容。
	turnKey := ""
	if sessKey == "" {
		turnKey = session.TurnKey(body)
	}

	// 在途租约：成功选中即占名额；函数出口（含成功 return 与 panic）统一释放。
	var heldUID string
	defer func() {
		if heldUID != "" {
			h.cfg.Pool.Release(heldUID)
		}
	}()
	releaseHeld := func() {
		if heldUID != "" {
			h.cfg.Pool.Release(heldUID)
			heldUID = ""
		}
	}
	// unbindSticky 解绑当前会话粘性号（stickyUID 非空时）。供「粘性号不可用/被抢」与 fail 共用。
	// 幂等：stickyUID 已空则空操作；不会误解绑其他轮的绑定。仅当 Session != nil 时 stickyUID 才会非空。
	unbindSticky := func() {
		if stickyUID != "" {
			h.cfg.Session.Unbind(sessKey)
			stickyUID = ""
		}
	}
	// fail 在轮转失败分支统一：释放租约 + 若失败号正是粘性号则解绑（下次请求重新分配）。
	fail := func(uid string) {
		releaseHeld()
		if stickyUID != "" && uid == stickyUID {
			unbindSticky()
		}
	}

	// 系统提示词改写（出站前、轮转前；每个请求一次）。
	//   - custom：用自有提示词替换客户端 system/developer（从源头消灭 system 指纹误报）。
	//   - passthrough + 降级期：前置 Degraded 中性提示词（保留客户端 system）直达，
	//     不再先撞 400。缺陷修复 2026-10-25：旧版 Rewrite 整体替换，降级期内客户端
	//     system 全部静默丢失；改用 Prepend 保留原文，仅在前面加中性提示词。
	//   - passthrough 非降级期：透传客户端原始 system（不改写）。
	// 上游排队拥堵短闸（queuebusy.go）：闸开期间直接 429 快速失败，**不选号**——
	// 此时撞上游只会换来又一枚 6021，且旧逻辑会把这枚 6021 记成账号级冷却，
	// 白白烧掉一个健康号的冷却预算。返回 retry_after 让客户端自己安排重试。
	if on, left := h.queueBusy.active(); on {
		writeOpenAIErrorWithRetry(w, http.StatusTooManyRequests, "rate_limit_error", "queue_busy",
			"upstream queue is busy, please retry later", left)
		st.status = http.StatusTooManyRequests
		return
	}

	degradedApplied := false
	switch {
	case h.cfg.PromptMode == "custom" && h.cfg.PromptText != "":
		body = prompt.Rewrite(body, h.cfg.PromptText)
	case h.cfg.PromptMode == "passthrough" && h.degrade.Active():
		body = prompt.Prepend(body, prompt.Degraded)
		degradedApplied = true
	}

	// outbound model 名重写为 bareModel（D6）：realm 前缀是网关侧路由协议，
	// 上游只认裸名，出站前必须落定。比较基准是 bodyModel（请求体里当前的名字），
	// 只有不同才改写（相同则保住原字节）。
	if bodyModel != bareModel {
		body = rewriteModel(body, bareModel)
	}

	// 会话头族（issue #35）：后台按 X-Conversation-Request-ID（对话轮级）聚合请求，
	// 官方客户端一次 user send 内所有 tool call/重试/换号复用同一个 ID。此处**轮转
	// 循环外**生成一次，循环内每次出站原样复用 → 换号/重试/降级全部同 ID，后台不再
	// 碎片化（此前网关一个都不发，上游按 HTTP 请求逐条记账，同一对话几十上百个
	// RequestID）。
	//   - conversationID：body 提取（透传客户端原值，缺省空串——不伪造，见
	//     ResolveConversationID；官方后台不校验一致，空会话则不建立聚合键）；
	//   - conversationRequestID：入站 X-Conversation-Request-ID 透传优先（客户端已
	//     有自己的对话轮 ID 则以客户端为准），否则按粘性 key 进程内稳定生成（同会话
	//     恒同值）；粘性 key 也为空时走轮级兜底（session.TurnKey/TurnRequestID），
	//     无 user 消息时退化成本请求级 NewMessageID——轮转内捕获一次即共享；
	//   - messageID 在 ChatHeaders 内每条消息生成（消息级独立，无需外部可见）。
	chatMeta := upstream.ChatMeta{ConversationID: session.ResolveConversationID(body)}
	if v := r.Header.Get("X-Conversation-Request-ID"); v != "" {
		chatMeta.ConversationRequestID = v
	} else if sessKey != "" {
		chatMeta.ConversationRequestID = session.RequestIDForKey(sessKey)
	} else {
		// 无会话键客户端：轮级兜底——同轮内 tool call 多轮 / 换号重试 / 降级重发
		// 共享同键，用户发下一条消息自动换键。
		chatMeta.ConversationRequestID = session.TurnRequestID(turnKey)
	}
	chatMeta.TraceID = r.Header.Get("X-Trace-ID")

	for i := 0; i < h.cfg.MaxRotate; i++ {
		// 选号：粘性号优先（PickByUIDForModel 已校验该模型可用性 + 在途未满），否则普通轮换。
		var acct *auth.Auth
		if stickyUID != "" {
			acct = h.cfg.Pool.PickByUIDForModel(stickyUID, bareModel)
			if acct == nil || (realm != "" && acct.Realm() != realm) {
				// 粘性号在当前模型不可用（冷却/占满/该模型被 6004 限额）或 realm 不符 → 解绑。
				unbindSticky()
			}
		}
		if acct == nil {
			// 模型感知 + realm 感知选号：模型非空时启用 6004 模型级冷却豁免
			// （healthyForModel），realm 谓词过滤跨域账号。
			acct = h.cfg.Pool.PickExcludingForRealm(tried, bareModel, realm)
		}
		if acct == nil {
			st.status = http.StatusServiceUnavailable
			break
		}
		st.uid = acct.UID
		tried[acct.UID] = true

		// 占用在途名额：Pick 已跳过满额账号，此处 CAS 兜底并发抢名额的竞态。
		if !h.cfg.Pool.Acquire(acct.UID) {
			// 若被抢的正是粘性号，立即解绑并回落普通轮换，避免下一轮仍撞同一个
			// 满载粘性号再浪费一次粘性命中往返（语义与 fail()/粘性命中-nil 的解绑一致）。
			if stickyUID != "" && acct.UID == stickyUID {
				unbindSticky()
			}
			if !rotateBackoff(i, r.Context()) {
				// 客户端已断连：换号重试无意义，终止轮转走末端错误透传。
				break
			}
			continue // 最后一个名额被并发抢走 → 换号
		}
		heldUID = acct.UID

		// token 临近过期 → 先 refresh（失败冷却换号）
		if acct.NeedsRefresh(h.cfg.RefreshSkew) {
			if err := h.cfg.Upstream.RefreshToken(acct); err != nil {
				lastErr = err
				var ue *upstream.Error
				if errors.As(err, &ue) && ue.Kind == upstream.ErrSessionDead {
					// 12153 一次失败不杀号（临时触发会误杀）：与 scheduler keepalive/checkin
					// 同口径走连续计数，达到 sessionDeadThreshold 才禁用。
					h.cfg.Pool.NoteSessionDead(acct.UID)
				} else {
					h.cfg.Pool.NoteError(acct.UID)
				}
				fail(acct.UID)
				if !rotateBackoff(i, r.Context()) {
					break // ctx 取消：终止轮转（refresh 失败换号退避，WAF P0-2）
				}
				continue
			}
			acct.BackfillRealm() // 老 auth 空 realm → 落盘前补标识（幂等：已有不动）
			if err := acct.SaveAtomic(); err != nil {
				// 刷新成功但落盘失败：下次启动会用旧 token，必须暴露
				log.Printf("ERR: [server] chat refresh uid=%s: save auth failed: %v", logfmt.UID8(acct.UID), err)
			}
		}

		// 客户端 IP 透传（仅 PassthroughIP 开启）：按请求取首段作为参数传入 ChatStream，
		// 不再读写共享字段——并发请求各自携带独立 IP，互不串扰（issue：ClientIP 竞态）。
		var clientIP string
		if h.cfg.Upstream.PassthroughIP {
			clientIP = upstream.ExtractClientIP(r)
		}
		// 传 r.Context()：客户端断连/请求取消立即中断在途上游调用并释放租约，
		// 不再让"幽灵请求"占满账号在途名额直到 IdleTimeout。
		rc, status, respBody, terr := h.cfg.Upstream.ChatStreamContext(r.Context(), acct, body, clientIP, chatMeta)
		// 分类信封一次成型：upstream 已在错误路径返回 *upstream.Error（Kind +
		// Retry-After 头解析，见 ChatStreamContext 注释）。传输层错误（非 *Error）走
		// 抖动换号分支；防御分支（terr 为 nil 但 status>=400，如 ErrNone 兜底）回落
		// 本地 Classify，双保险不改变语义。
		var uerr *upstream.Error
		if errors.As(terr, &uerr) {
			status = uerr.Status
		}
		if uerr == nil && terr != nil {
			// 网络层抖动：只换号，不喂熔断计数（传输层错误对连续失败连坐熔断过于严苛）。
			// 连败兜底（issue #114）：喂连败计数——连不上上游是「不知道原因的失败」，
			// 连败 N 次临时出池，单次/偶发不罚（NoteFailures 内部达阈才动作）。
			// 上游 client 已打 transport error 日志。
			st.status = http.StatusServiceUnavailable
			lastErr = terr
			h.cfg.Pool.NoteFailures(acct.UID)
			fail(acct.UID)
			if !rotateBackoff(i, r.Context()) {
				break // ctx 取消：终止轮转（传输层错误换号退避，WAF P0-2）
			}
			continue
		}
		if status >= 400 {
			st.status = status
			var kind upstream.ErrKind
			if uerr != nil {
				kind = uerr.Kind
			} else {
				kind = upstream.Classify(status, string(respBody))
				uerr = &upstream.Error{Kind: kind, Status: status, Msg: string(respBody)}
			}
			// 11102「该后端无此模型」：确定性答复，立即回 404，**不轮转**——
			// 模型在后端不存在，换多少个账号都是同一答复；继续轮转只会把
			// MaxRotate 个账号逐个打一遍并留下无意义的负缓存。语义映射为标准
			// OpenAI invalid_request_error，让 new-api 立即把该模型标记为不可用，
			// 而不是按 503 反复重试。
			if kind == upstream.ErrModelBlocked {
				h.applyErrorPolicy(acct.UID, kind, string(respBody), bareModel, uerr)
				fail(acct.UID)
				msg := upstream.ErrorMessage(string(respBody))
				if strings.TrimSpace(msg) == "" {
					msg = "model not available"
				}
				writeOpenAIErrorFull(w, http.StatusNotFound, "invalid_request_error", "model_not_found",
					msg, time.Time{}, 0,
					upstream.ErrorCode(string(respBody)), upstream.ErrorRequestID(string(respBody)))
				st.status = http.StatusNotFound
				return
			}
			// 内容拦截误报（passthrough 模式首遇）：判定为 system 指纹误报，
			// 触发降级（TTL 默认 30m，可配 prompt.degrade_ttl / degrade_disabled），
			// 同请求内重试。降级改写用 Prepend 而非 Rewrite（缺陷修复 2026-10-25）：
			// Rewrite 会删除客户端全部 system——降级的本意只是“避开 system 指纹”，
			// 不该把用户角色/格式/工具约束一并吞掉（静默失效，多租户下尤其严重）。
			// 第二次仍被拦（用户内容本身触发审核）→ 回内容防火墙错误（见下分支）。
			// 内容问题非账号问题：applyErrorPolicy 不罚账号（见 ErrContentBlocked 分支）。
			if kind == upstream.ErrContentBlocked && h.cfg.PromptMode == "passthrough" && !degradedApplied {
				h.degrade.Trigger(h.cfg.DegradeTTL)
				body = prompt.Prepend(body, prompt.Degraded)
				degradedApplied = true
				delete(tried, acct.UID) // 单账号池也能拿到重试机会（降级重试占一次名额）
				releaseHeld()
				log.Printf("WARN: [server] content-blocked (likely fingerprint false positive) -> degraded prompt retry (until %s)",
					h.degrade.Until().Format("15:04:05"))
				continue
			}
			if kind == upstream.ErrQueueBusy {
				// 上游排队拥堵（6020/6021/6022）：全局容量饱和，与账号无关。
				// **不罚账号**（applyErrorPolicy 该分支零动作），开进程级短闸并立即
				// 终止轮转——继续换号只会换来又一枚 6021，还会把更多健康号白白冷却。
				// 优先用上游 body 给的 data.retry_after（6020 常态 40s），没有则用默认。
				d, _ := upstream.ParseQueueRetryAfter(string(respBody))
				until := h.queueBusy.trigger(d, upstream.QueueBusyCode(string(respBody)))
				h.applyErrorPolicy(acct.UID, kind, string(respBody), bareModel, uerr)
				fail(acct.UID)
				left := time.Until(until)
				if left <= 0 {
					left = queueBusyMin
				}
				writeOpenAIErrorWithRetry(w, http.StatusTooManyRequests, "rate_limit_error", "queue_busy",
					"upstream queue is busy, please retry later", left)
				st.status = http.StatusTooManyRequests
				return
			}
			if kind == upstream.ErrContentBlocked {
				// 内容命中网关内容防火墙：立即回客户端，**不轮转**——换任何账号都会撞同一
				// 审核，轮转纯属浪费时间。不罚账号（ErrContentBlocked 分支无冷却/熔断/NoteError）。
				// error-passthrough：message 装上游 body 原文（code/msg/requestId 原样，
				// 任务书授权上游错误码/账号语义对客户端可见），不再改写成网关固定文案。
				h.applyErrorPolicy(acct.UID, kind, string(respBody), bareModel, uerr)
				fail(acct.UID)
				msg := string(respBody)
				if strings.TrimSpace(msg) == "" {
					// 空 body 兜底：无上游原文可透传，保留可读分类文案（不编造原文）。
					msg = "content blocked by upstream content firewall"
				}
				writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "content_blocked", msg)
				st.status = http.StatusBadRequest
				return
			}
			// 11115「prompt is too long」：立即透传上游原文回客户端，**不罚号不轮转**
			// ——上下文超限是请求的问题（同一 body 换任何号都超限，白扔健康号配额；
			// 与 WAF IP fail-fast 同哲学：确定与账号无关的错误直接终止轮转）。
			// applyErrorPolicy ErrPromptTooLong 分支零动作（不冷却/不熔断/不 NoteError，
			// 不喂连败），fail 只释放租约。error-passthrough：message 装上游 body 原文
			// （code/msg/requestId 原样，含真实 token 数与上限值——上游原文是最有价值
			// 的错误信息，客户端必须看到，禁止固定词覆盖）。
			if kind == upstream.ErrPromptTooLong {
				h.applyErrorPolicy(acct.UID, kind, string(respBody), bareModel, uerr)
				fail(acct.UID)
				writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "prompt_too_long", promptTooLongMessage(string(respBody)))
				st.status = http.StatusBadRequest
				return
			}
			// lastErr 携带完整 body（uerr.Msg 在 upstream 侧截断 200 字符，透传语义
			// 5755fe3 要求原文全量）+ Kind/RetryAfter（末端映射与冷却时长共用）。
			lastErr = &upstream.Error{Kind: kind, Status: status, Msg: string(respBody), RetryAfter: uerr.RetryAfter}
			h.applyErrorPolicy(acct.UID, kind, string(respBody), bareModel, uerr)
			fail(acct.UID)
			// WAF IP 级 fail-fast（优先于 rotateBackoff 退避——IP 级拦截时退避无意义，
			// 任务书设计纪律）：该次 WAF 403 喂入 IP 级状态机，若激活（短窗多号命中，
			// IP 被拦而非账号）则立即终止轮转——继续换号只会把请求放大 MaxRotate 倍
			// 打同一出口 IP，加重风控。账号级软冷却已在上方 applyErrorPolicy 照常记账
			// （单号偶发 403 仍冷却），IP 级状态只改变「是否继续轮转」——协同不叠加。
			if kind == upstream.ErrWafBlock && h.wafIP.noteWaf(acct.UID) {
				break
			}
			if !rotateBackoff(i, r.Context()) {
				break // ctx 取消：终止轮转（分类错误换号退避，WAF P0-2）
			}
			continue
		}
		h.cfg.Pool.NoteSuccess(acct.UID)
		// 11102 负缓存清命：该账号该模型实测成功，立即解除避让（不必等 TTL 到期）。
		// BlockModelClear 按 "11102" reason 前缀识别，只清 11102 条目、不碰 6004 独立冷却。
		h.cfg.Pool.BlockModelClear(acct.UID, bareModel)
		// 粘性跟随最终成功号：本轮成功的账号成为该会话的粘性绑定（覆盖旧绑定）。
		// 若 sticky 号失败、轮换到别的号成功，这里把会话重绑到新号，多轮对话下一跳不再随机抽。
		if sessKey != "" && h.cfg.Session != nil {
			h.cfg.Session.Bind(sessKey, acct.UID)
		}
		if peek.Stream {
			// 流式：透传结束后立即关闭上游 body，避免 defer 在轮转场景下堆积 fd。
			st.status = http.StatusOK
			stats := newChatStatsReaderSince(rc, st.start)
			_ = outcome.Stream(w, stats, outcomeMeta{Model: requestedModel})
			st.ttfb = stats.TTFB()
			st.toks, _ = stats.Tokens()
			// 成本账本：末帧 usage 带 credit 与 token 总数时记录实测单价，
			// 供下次选号把免费/便宜的号排在前面。
			if credit, ok := stats.Credit(); ok {
				h.cfg.Pool.NoteModelCost(acct.UID, bareModel, credit, stats.TotalTokens())
			} else if _, hasUsage := stats.Tokens(); hasUsage {
				// R9(c) 防护观测：usage 存在但 credit 缺失（如 global SSE 末帧未带 credit）。
				// 不算合法成本观测（缺失≠0），仅记一条 WARN 协助排障，绝不写入账本。
				log.Printf("WARN: [server] stream usage without credit uid=%s model=%s (no cost observation)", logfmt.UID8(acct.UID), bareModel)
			}
			rc.Close()
			return
		}
		resp, err := upstream.Aggregate(rc)
		rc.Close()
		if err != nil {
			// 上游流解析失败：客户端还没看到任何输出，回 502 并告知原因。
			// err 文本可能含真名（上游 body 片段），走伪装替换。
			writeOpenAIError(w, http.StatusBadGateway, "api_error", "upstream_parse", err.Error())
			st.status = http.StatusBadGateway
			return
		}
		writeJSON(w, http.StatusOK, outcome.NonStream(resp, outcomeMeta{Model: requestedModel}))
		st.status = http.StatusOK
		st.toks = completionTokens(resp)
		// 成本账本（非流式）：从聚合响应的 usage 取 credit 与 token 总数。
		if credit, total, ok := usageCreditTotal(resp); ok {
			h.cfg.Pool.NoteModelCost(acct.UID, bareModel, credit, total)
		}
		return
	}
	// 末端错误：统一构造标准 OpenAI error 对象（message/type/param/code），并按上游
	// 业务语义映射 HTTP 状态与 type——new-api 等下游只认这个形状；早期把整段上游
	// JSON 塞进 message 会导致解析失败、错误被记成成功（type=2）。
	//
	//   - 6004 / 其它限流 → 429 rate_limit_error（附 Retry-After / X-RateLimit-Reset）
	//   - 11140（账号风控）→ 403 permission_error
	//   - 11102（模型不存在）→ 404 invalid_request_error（正常在轮转内 fail-fast 返回，
	//     此处为防御兜底）
	//   - 其余 → 503/502 api_error（网关侧无健康账号/上游故障）
	// 上游 requestId 与原始业务 code 通过响应头保留，便于排查。
	// 本地调度类错误（无可用账号 acct==nil、传输层抖动、非上游返回的 lastErr）保留
	// 自有文案 no_healthy_account（本地错误没有上游原文可透传，不编造）。
	status := http.StatusServiceUnavailable
	errType := "api_error"
	code := "no_healthy_account"
	msg := "all accounts are temporarily unavailable, please retry later"
	var resetAt time.Time
	var retryAfter time.Duration
	upstreamCode, requestID := "", ""
	var ue *upstream.Error
	if errors.As(lastErr, &ue) {
		upstreamCode = upstream.ErrorCode(ue.Msg)
		requestID = upstream.ErrorRequestID(ue.Msg)
		upstreamMsg := upstream.ErrorMessage(ue.Msg)
		if upstreamMsg != "" {
			msg = upstreamMsg
		}
		switch ue.Kind {
		case upstream.ErrSoftRate:
			status = http.StatusTooManyRequests
			errType = "rate_limit_error"
			code = "rate_limit_exceeded"
			if t, ok := upstream.ParseRateReset(ue.Msg); ok {
				resetAt = t
			}
			if ue.RetryAfter > 0 {
				retryAfter = ue.RetryAfter
			}
			if strings.TrimSpace(msg) == "" {
				msg = "rate limited: all accounts are cooling down, please wait a moment and try again"
			}
		case upstream.ErrQueueBusy:
			status = http.StatusTooManyRequests
			errType = "rate_limit_error"
			code = "queue_busy"
			if d, ok := upstream.ParseQueueRetryAfter(ue.Msg); ok {
				retryAfter = d
			}
			if strings.TrimSpace(msg) == "" {
				msg = "upstream queue is busy, please retry later"
			}
		case upstream.ErrModelBlocked:
			// 防御兜底：正常已在轮转内 404 fail-fast 返回。
			status = http.StatusNotFound
			errType = "invalid_request_error"
			code = "model_not_found"
		case upstream.ErrAccountFault:
			status = http.StatusForbidden
			errType = "permission_error"
			if upstream.IsAccountRestricted(ue.Msg) {
				code = "account_restricted"
				msg = upstream.AccountRestrictedMessage(ue.Msg)
			} else {
				code = "account_fault"
			}
		case upstream.ErrHardCredit:
			code = "insufficient_quota"
		case upstream.ErrServer:
			code = "upstream_error"
		case upstream.ErrWafBlock:
			errType = "permission_error"
			if h.wafIP.active() {
				// IP 级拦截措辞（fail-fast 终止路径）：上游原文优先；空 body 时才用
				// 本地可读文案——网关出口 IP 被 WAF 拦截、轮转已止损、窗口 X 秒后
				// 自动解除。客户端提前重试无意义（换号不换 IP）。
				code = "waf_ip_blocked"
				if strings.TrimSpace(upstreamMsg) == "" {
					msg = "waf ip-level block: upstream firewall is blocking the gateway IP, rotation stopped; retry after the block window expires"
				}
			} else {
				code = "waf_blocked"
			}
		case upstream.ErrSessionDead:
			code = "upstream_session_expired"
		case upstream.ErrNotFound:
			status = http.StatusNotFound
			errType = "invalid_request_error"
			code = "not_found"
		case upstream.ErrBadParams, upstream.ErrClient:
			// 请求体/参数问题：换号也无济于事，按客户端错误立即返回 400，
			// 避免下游把它当 503 可重试故障反复重放。
			status = http.StatusBadRequest
			errType = "invalid_request_error"
			code = "invalid_request"
		}
	}
	if strings.TrimSpace(msg) == "" {
		msg = "all accounts are temporarily unavailable, please retry later"
	}
	// 末端错误同样走伪装：msg 里可能带真名（上游 body 原文），不回写就等于
	// 把「你被换了模型」直接写给客户端。
	writeOpenAIErrorFull(w, status, errType, code, msg, resetAt, retryAfter, upstreamCode, requestID)
	st.status = status
}

// promptTooLongMessage 11115 透传 message：上游 body 原文（含真实 token 数/
// 上限值/requestId，客户端自行排查）；空 body 兜底为可读分类短文案（不编造原文）。
func promptTooLongMessage(body string) string {
	if strings.TrimSpace(body) == "" {
		return "prompt is too long"
	}
	return body
}

// rotateBackoff 轮转间指数退避 + 抖动（WAF 403 修复 P0-2，报告 §6）：
// 第 i 次轮转失败（continue 换号前）等待 backoffAfter(i)（500ms·2^i 封顶 8s，
// ±25% 抖动），ctx 取消（客户端断连/优雅停机）返回 false——调用方立即终止轮转
// （客户端已走，换号重试无意义）。退避是「换号前歇一下」让上游频控窗口滑过；
// 正常单号请求（首次成功）不经过本函数，零开销。
func rotateBackoff(i int, ctx context.Context) bool {
	d := backoffAfter(i)
	if d <= 0 {
		return ctx.Err() == nil
	}
	if !sleepCtx(ctx, d) {
		log.Printf("WARN: [server] rotate backoff aborted: ctx cancelled")
		return false
	}
	return true
}

// applyErrorPolicy 按错误分类对账号施加冷却/禁用/熔断策略（最终版状态机）。
// kind 是唯一权威分类（来自 upstream.Classify / ChatStreamContext 的 *Error 信封），
// 此处不再按原始 status 二次判断。仅在 chatCompletions 轮转循环内调用：内容拦截
// 会立即 400 返回，其余种类 continue 换号（continue 前由 rotateBackoff 退避）。
//
// 九条路径，各司其职：
//   - ErrHardCredit → CooldownUntilTomorrow4AM：即时硬冷却到次日 04:00（等签到恢复）。
//   - ErrSoftRate → 优先对齐上游重置墙钟（带「将在 … 重置」时 6004 走模型级豁免、
//     非 6004 走账号级，均不指数堆加）；无重置时间才走有界退避（soft_rate 基数起、
//     softStreak 翻倍、封顶 soft_rate_max，冷却中兜底探测不翻倍）。P1-2 后冷却时长
//     优先采信 Retry-After 头（uerr.RetryAfter，body 文案墙钟之外的头形态来源）。
//   - ErrWafBlock → 账号级软冷却（WAF 403 修复 P0-1）：**不 Disable**——WAF 403 是
//     IP/指纹维频控信号（报告 §6：双账号 403 后账号本身健康），罚过即走、到期自愈。
//     时长优先 Retry-After 头（P1-2）；缺失按 wafCooldownBase(60s) 起 · 2^softStreak
//     封顶 soft_rate_max 的既有 CooldownSoftRate 有界退避（比 429 的 soft_rate 严：
//     基数小但响应快；WAF 信号带 IP 级粘性故指数升级保底存在）。基数经 jitterDur
//     抖动（复用 backoff.go 单一抖动来源，防多账号同相位冷却到期再聚团）。
//   - ErrNotFound → Cooldown(CoolSoft, notFoundCooldown 固定 60s)：短冷却防雪崩，不随 soft_rate 退避。
//   - ErrSessionDead → Disable：session 死亡，永久禁用（需人工重登）。
//   - ErrContentBlocked → 不罚账号（无冷却/熔断/NoteError）；passthrough 首遇触发
//     降级重试，最终仍拦则回 400 content_blocked（防火墙文案，不含账号/错误码）。
//   - ErrBadParams → 不罚账号（无冷却/熔断/NoteError，同 ErrContentBlocked 待遇），但仍轮转。
//   - ErrPromptTooLong → 11115「prompt is too long」：请求的问题不是账号的问题
//     （同一 body 换任何号都超限）。零动作（不冷却/不熔断/不 NoteError、不喂连败，
//     同 ErrContentBlocked 待遇），chatCompletions 已直接透传原文返回不轮转——
//     该分支只为文档完备，不指望走到换号路径。
//   - ErrServer → NoteError：喂单一连续失败计数器 fails + 累计错误 errTotal，
//     达到 breakerThreshold 触发熔断（指数退避）。
//   - ErrModelBlocked → BlockModelBackoff：(账号, 模型) 11102 负缓存避让（复用 modelCooldowns
//     机制，Until=指数退避 TTL，选号侧 healthyForModel 避开，切模型即可用）。
//   - 其他（default：ErrClient/ErrNone）→ 只换号不罚（防雪崩），不喂熔断；ErrClient
//     额外喂连败计数（NoteFailures，issue #114）：未知 4xx 连败 N 次临时出池——
//     「不知道原因的兜底」，与冷却「知道原因的惩罚」并存取更长者不叠加（health
//     或门；带权威分类的错误不喂连败，防重复计罚）。ErrNone 零防御路径不喂。
//
// body 仅在 ErrSoftRate 分支用于识别上游 6004 模型级限流并解析重置时间；model 为请求
// 携带的模型名（触发 6004 时记录以便后续切模型豁免）。uerr 是 ChatStreamContext 返回的
// 分类信封（可携带 RetryAfter，P1-2）；零值/防御路径下为 nil，冷却时长回落既有计算。
//
// 恢复出口：CoolSoft/CoolHard 各自到期自动恢复；熔断按其指数退避截止到期；
// 成功（NoteSuccess）清 fails/熔断；签到解冻（ReenableIfCredits→reviveCoolingLocked）只清冷却，不动熔断。
// sessionDeadReasonFor 区分「session 失效（12153）」与「401 凭据被拒」两种禁用原因。
func sessionDeadReasonFor(body string) string {
	if strings.Contains(body, "12153") {
		return "12153 session dead"
	}
	return "401 credential rejected"
}

func (h *Handler) applyErrorPolicy(uid string, kind upstream.ErrKind, body, model string, uerr *upstream.Error) {
	switch kind {
	case upstream.ErrHardCredit:
		// 402 + 余额关键词即积分耗尽：同步冷却到次日 04:00（签到任务 09/21 点恢复），
		// 不需要异步核查（冗余）。立即换号。
		h.cfg.Pool.CooldownUntilTomorrow4AM(uid, "余额不足")
	case upstream.ErrQueueBusy:
		// 上游排队拥堵（6020/6021/6022）：**不罚账号**（不写 until、不计 softStreak、
		// 不喂熔断/连败）——这是全局容量饱和，与账号、与模型都无关。旧逻辑归
		// ErrSoftRate 走账号级软冷却，一次拥堵把 25/31 个账号逐个罚下（2026-10-26
		// 事故）。改由进程级短闸统一退避（queueBusyGate），已在 chatCompletions 的
		// 错误分支里开闸并终止轮转。
		// 这里保持零动作：即使被调用也不该产生任何账号级副作用。
	case upstream.ErrSoftRate:
		// 模型作用域限流/配额优先（6004 用量超限 / 14003 模型繁忙 / 14018 该模型额度
		// 耗尽）：一律记到 modelCooldowns[model]（切模型即可用），**绝不**写账号级 until。
		// 线上误判事故：14003/14018 被当作账号级软冷却，一个 glm-5.3 的上游繁忙/额度把
		// 整账号（含 deepseek）一起罚掉，20 账号池被推到 12+ 冷却、6h 内 122 次 503。
		if code := upstream.ModelRateLimitCode(body); code != "" {
			reason := "6004 model rate limit"
			base := h.cfg.SoftCooldown
			switch code {
			case upstream.ModelBusyCode():
				reason = "14003 model busy"
				base = jitterDur(modelBusyCooldown) // 瞬时拥塞：短避让 + 抖动防同相位
			case upstream.ModelQuotaCode():
				reason = "14018 model quota"
			}
			if resetAt, ok := upstream.ParseRateReset(body); ok {
				// 带上游权威重置墙钟（6004 常态）→ 对齐该时刻（截断到 soft_rate_max）。
				h.cfg.Pool.CooldownSoftForModel(uid, h.cfg.SoftCooldown, resetAt, model, reason)
				return
			}
			// 无重置墙钟（14003/14018 常态）→ 模型级有界 TTL，不污染账号级。
			h.cfg.Pool.CooldownModelSoftRate(uid, base, model, reason)
			return
		}
		// 账号级软限流（非模型作用域）：保持既有账号级 until 语义。
		// 统一对齐上游重置时间：只要 body 带「将在 … 重置」，无论 code 是 11140
		// rate-limiting 等形态，都精确冷却到该墙钟、绝不 softStreak 指数堆加。
		if resetAt, ok := upstream.ParseRateReset(body); ok {
			h.cfg.Pool.CooldownSoftRate(uid, h.cfg.SoftCooldown, resetAt, "429 rate limit")
			return
		}
		// P1-2：body 无重置文案但带 Retry-After 头 → 冷却到该时刻（不做指数堆加，
		// 与重置墙钟同一对齐语义）。头优先于「有界退避」，但**低于** body 重置文案
		// （上方已 return）——文案是上游更权威的口径（WAF 403 报告 §2.1：intl CLI
		// 同序，Retry-After 也只在无重置文案时兜底）。
		if uerr != nil && uerr.RetryAfter > 0 {
			h.cfg.Pool.CooldownSoftRate(uid, h.cfg.SoftCooldown, time.Now().Add(uerr.RetryAfter), "429 rate limit (retry-after)")
			return
		}
		// 无重置时间 → 账号级有界退避（soft_rate 基数起、softStreak 翻倍、封顶
		// soft_rate_max）；已在冷却中的兜底探测不翻倍（见 CooldownSoftRate）。
		h.cfg.Pool.CooldownSoftRate(uid, h.cfg.SoftCooldown, time.Time{}, "429 rate limit")
	case upstream.ErrWafBlock:
		// P0-1：WAF 403（无业务信封拦截形态）。软冷却复用 CooldownSoftRate 家族
		// （不新建平行冷却系统）：基数 wafCooldownBase（60s，抖动后落 [45s,75s]）、
		// softStreak 指数升级、封顶 soft_rate_max、冷却中兜底探测不翻倍——全部继承
		// 既有语义。Retry-After 头优先（P1-2，WAF 拦截页可能带该头）。不 Disable。
		if uerr != nil && uerr.RetryAfter > 0 {
			h.cfg.Pool.CooldownSoftRate(uid, jitterDur(wafCooldownBase), time.Now().Add(uerr.RetryAfter), "waf 403 block (retry-after)")
			return
		}
		h.cfg.Pool.CooldownSoftRate(uid, jitterDur(wafCooldownBase), time.Time{}, "waf 403 block")
	case upstream.ErrSessionDead:
		// 两种终态同一条路：12153 业务信封（session 失效）与 401 无信封的凭据被拒
		// （APISIX 401 Authorization Required——账号过期 / 被吊销 / 被封）。原因
		// 分开写，面板才能让用户看出该重新登录还是该重新导入。
		h.cfg.Pool.Disable(uid, sessionDeadReasonFor(body))
	case upstream.ErrNotFound:
		// 404 短冷却（软冷却），防雪崩。固定 notFoundCooldown，不随 soft_rate 退避：
		// 偶发路径缺失不是限流信号，不该按限流惩罚升级。
		h.cfg.Pool.Cooldown(uid, pool.CoolSoft, notFoundCooldown, "upstream 404")
	case upstream.ErrAccountFault:
		// 账号级授权/配额故障按 msg 分野（口径与 Classify 的 accountFaultMarkers 一致）：
		//   - "request illegal"（code 11140）→ 上游**双语义**编码：内容安全审核未通过
		//     （/v2 的 displayMsg 明写「内容未通过安全审核，请调整后重试」）与账号级封禁
		//     共用同一 code+msg，响应上无法区分。**不能一次即永久禁用**——否则用户一条
		//     触发审核的 prompt 就把健康号永久踢出池（实测被禁号 billing/trial/models
		//     全 200、仅 chat 恒 403，refresh 换发新 token 后仍 403、UA 与路径全矩阵不敏感：
		//     凭证有效，是 chat 链路账号维度被拦）。改走 NoteIllegal 的连续阈值路径：
		//     达 illegalThreshold 次才 Disable。健康号撞审核后下次成功即清零、永不达阈；
		//     真封号每次 chat 必 11140，3 次轮换内即达阈（只多浪费 2 次请求）。
		//     **内容驱动保护**（illegalcontent.go）：若短窗内多个不同账号接连命中，
		//     说明拦截的是请求内容而非账号（一条坏 prompt 在轮转里连撞数号），
		//     此时不计任何账号的进度，并撤销先前窗内被误记的账号——否则一次坏 prompt
		//     会把整个号池的账号一起推近禁用阈值。
		//     措辞不写 "re-login required"：实测重登无效（refresh 成功、sub 不变、chat 仍 403），
		//     正确处置是在管理面板启用（ReviveDisabled）或等上游风控解除。
		//   - 14017（trial not activated）→ register 未完成，补完 register 后可能自愈，
		//     **保持软冷却**（禁用会让用户补完 register 后仍无法用）。
		// 两条路径对坏号都立刻换号（同一请求轮转出池），只是后续可恢复性不同。
		// 大小写不敏感（与 Classify 的 marker 匹配同口径）。
		if strings.Contains(strings.ToLower(body), "request illegal") {
			// 11140 明确账号风控（displayMsg「restricted due to unusual activity」/
			// 「账号已被限制」）：上游已确认封禁，立即硬冷却 6h 把号从轮转摘除，避免
			// 同一请求/后续请求反复命中该号。与内容审核语义区分：后者不含风控文案，
			// 继续走下方 NoteIllegal 连续阈值路径（防一条坏 prompt 误杀健康号）。
			if upstream.IsAccountRestricted(body) {
				h.cfg.Pool.Cooldown(uid, pool.CoolHard, accountRestrictedCooldown, "11140 account restricted")
				return
			}
			count, clearUIDs := h.illegalContent.noteIllegal(uid)
			for _, u := range clearUIDs {
				h.cfg.Pool.ClearIllegal(u)
			}
			if count {
				h.cfg.Pool.NoteIllegal(uid)
			}
			return
		}
		h.cfg.Pool.Cooldown(uid, pool.CoolSoft, h.cfg.SoftCooldown, "account fault (14017)")
	case upstream.ErrServer:
		// 5xx 上游故障：Classify 已把 ≥500 判为 ErrServer，在此喂熔断计数（不再手写 status>=500）。
		h.cfg.Pool.NoteError(uid)
	case upstream.ErrContentBlocked:
		// 内容策略拦截：内容问题非账号问题，不罚账号（无冷却/熔断/NoteError）。
		// passthrough 首遇由 chatCompletions 内降级重试处理；最终仍拦则回 400
		// content_blocked（防火墙文案），不再轮转、不暴露账号/冷却/错误码。
	case upstream.ErrPromptTooLong:
		// 11115「prompt is too long」：请求的问题不是账号的问题（同一 body 换任何
		// 号都超限）。零动作（不冷却/不熔断/不 NoteError，同 ErrContentBlocked
		// 待遇），chatCompletions 已直接透传原文返回不轮转——该分支只为文档完备，
		// 不指望走到换号路径。
	case upstream.ErrBadParams:
		// 请求体解析失败（400 + Unmarshal chat params failed / 11101）：发给上游的 body
		// 有问题（网关截断已由 413 消灭，剩余为客户端畸形 JSON）。换了账号照样 400，
		// 不罚账号（无冷却/熔断/NoteError，同 ErrContentBlocked 待遇）；但**仍然轮转**
		// ——不同账号可能有不同的模型权限，值得换号再试一次。
	case upstream.ErrModelBlocked:
		// 11102「该后端无此模型」：(账号, 模型) 负缓存避让。复用 modelCooldowns 机制
		// （与 6004 同域），写 modelCooldowns[model]，Until 为指数退避 TTL（6h 起、封顶
		// 24h）。选号侧 healthyForModel 对该账号自动避开该模型；切模型/切账号即可用。
		// 立即换号（本轮 continue），该账号该模型冷却，下次选号避开。
		h.cfg.Pool.BlockModelBackoff(uid, model, upstream.ModelBlockReason)
	default:
		// 其余（ErrClient/ErrNone）：只换号不罚（防雪崩），不喂熔断。
		// ErrClient（未知 4xx）喂连败计数（issue #114）：连续 N 次该形态失败 →
		// 账号临时出池（NoteFailures 达阈降权），单次/偶发不罚（不误伤）。ErrNone
		// 到这里属防御路径（status>=400 但分类成功），语义不明不喂。
		if kind == upstream.ErrClient {
			h.cfg.Pool.NoteFailures(uid)
		}
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	raw, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// writeOpenAIErrorWithRetry 带退避信息的 429 错误响应（排队拥堵/限流）。
// Retry-After 秒级头（RFC 7231）+ X-RateLimit-Reset（unix 秒）+ 响应体
// error.retry_after 字段，OpenAI 兼容客户端三种读法都有。
func writeOpenAIErrorWithRetry(w http.ResponseWriter, status int, errType, code, msg string, retryAfter time.Duration) {
	sec := int(retryAfter.Seconds())
	if sec < 1 {
		sec = 1
	}
	writeOpenAIErrorFull(w, status, errType, code, msg, time.Time{}, time.Duration(sec)*time.Second, "", "")
}

func writeOpenAIError(w http.ResponseWriter, status int, errType, code, msg string) {
	writeOpenAIErrorFull(w, status, errType, code, msg, time.Time{}, 0, "", "")
}

// writeOpenAIErrorFull 写出标准 OpenAI error 对象：
//
//	{"error":{"message":…,"type":…,"param":null,"code":…}}
//
// 429 额外写退避头（Retry-After / X-RateLimit-Reset / X-RateLimit-Remaining），
// 让客户端能自行安排退避；上游原始业务 code 与 requestId 通过
// X-Upstream-Code / X-Upstream-Request-Id 保留（message 只放纯文本，不再塞整段 JSON）。
func writeOpenAIErrorFull(w http.ResponseWriter, status int, errType, code, msg string,
	resetAt time.Time, retryAfter time.Duration, upstreamCode, requestID string) {
	if upstreamCode != "" {
		w.Header().Set("X-Upstream-Code", upstreamCode)
	}
	if requestID != "" {
		w.Header().Set("X-Upstream-Request-Id", requestID)
	}
	errObj := map[string]any{
		"message": msg,
		"type":    errType,
		"param":   nil,
		"code":    code,
	}
	if status == http.StatusTooManyRequests {
		if resetAt.IsZero() && retryAfter > 0 {
			resetAt = time.Now().Add(retryAfter)
		}
		if !resetAt.IsZero() {
			sec := int(time.Until(resetAt).Seconds())
			if sec < 1 {
				sec = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(sec))
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
			w.Header().Set("X-RateLimit-Remaining", "0")
			errObj["retry_after"] = sec
		}
	}
	writeJSON(w, status, map[string]any{"error": errObj})
}
