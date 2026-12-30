<p align="center">
  <img src="https://raw.githubusercontent.com/DGZSbot/ai-icon/refs/heads/main/WorkBuddy.png" alt="WorkBuddy2API" width="120">
</p>

<h1 align="center">WorkBuddy2API</h1>

<p align="center">
  <b>把 CodeBuddy 账号变成 OpenAI 兼容 API 的多账号网关</b><br>
  OAuth 登录 · 账号池轮转 · 熔断与冷却 · 会话粘性 · 积分补充
</p>

<p align="center">
  <img alt="Go" src="https://img.shields.io/badge/Go-1.22.5-00ADD8?logo=go&logoColor=white&style=flat-square">
  <img alt="API" src="https://img.shields.io/badge/API-OpenAI_Compatible-412991?style=flat-square">
  <img alt="Deploy" src="https://img.shields.io/badge/Deploy-Docker_Compose-2496ED?logo=docker&logoColor=white&style=flat-square">
  <img alt="Transport" src="https://img.shields.io/badge/Transport-SSE%20%2F%20Streaming-0DBD8B?style=flat-square">
  <a href="https://t.me/sliverkiss_blog"><img alt="Telegram" src="https://img.shields.io/badge/Telegram-%E9%A2%91%E9%81%93-blue?logo=telegram&logoColor=white&style=flat-square"></a>
</p>

---

## 项目简介

WorkBuddy2API 是一个自托管的 **OpenAI 兼容上游网关**，将 ```CodeBuddy``` 账号包装为统一的 `/v1/chat/completions` 服务，并额外提供原生 **Responses API**（`/v1/responses`，Codex CLI 等 Agent 客户端使用）。

### 本项目做什么

- 通过 **OAuth 设备授权**（`login.sh`）获取账号凭证，在网关侧做 token 自动刷新、账号池调度与流量治理；
- 面向 **个人多账号** 场景：多账号共享、单号故障自动换号、冷却 / 熔断防止雪崩、会话粘性保证多轮上下文不跳号；
- 对客户端只暴露 OpenAI 兼容接口，现有 SDK / 前端 / 工具 **零改造接入**；
- 原生提供 **Responses API**（`/v1/responses`），让 Codex CLI 等 Responses 协议客户端可直接接入（上游只有 chat 协议，转换在网关边界完成，详见[Responses API 支持](#responses-api-支持-v1responses)）。

### 本项目不做什么

- **只做上游网关，不做下游协议转换** — 本项目仅负责对接上游 ```CodeBuddy``` 并暴露 OpenAI Chat 协议；Anthropic Messages、Gemini 等其他协议的适配应由下游网关负责。
  - 唯一的例外是 **Responses API**（`/v1/responses`）：它不是"另一个厂商的协议"，而是 OpenAI 自家 Agent 客户端的原生调用形态，且上游无此端点、下游无法代做（Codex 直连 base_url 时不会经过中间网关），因此由本网关在边界双向翻译。详见[Responses API 支持](#responses-api-支持-v1responses)。
- **不内嵌 Web 管理面板** — 网关核心保持精简，可视化面板作为独立项目维护，数据直取上游接口，不增加网关适配负担。

### 社区前端面板

需要 Web 管理面板的用户，可部署以下符合本理念的社区项目（独立维护，与网关解耦）：

- [workbuddy2api-gui](https://github.com/287775856/workbuddy2api-gui) — 账号池状态可视化面板
- [workbuddy-manager](https://github.com/ithtelab/workbuddy-manager) — 账号管理工具

> ⚠️ 合规须知：本项目是**非官方**网关，使用 ```CodeBuddy``` 账号作为上游，**仅限本人授权账号、本机 / 私有环境测试**。详细边界见[安全与合规](#安全与合规)。

📖 完整文档见 [GitHub Wiki](https://github.com/Sliverkiss/workbuddy2api/wiki)。

## 核心能力

### 账号池治理

- **OAuth 设备授权登录** — `login.sh` 一条命令完成：取授权 URL → 浏览器登录 → token 轮询 → 凭证落盘 → 重启加载，全程无 PKCE（state 由服务端签发），重复执行即可连续添加多账号
- **四因子加权随机选号** — `credits 比例 ×10 + 闲置补偿 + 成功率 ×3 + 快过期积分占比 ×8` 四项加权（`pool.expiring_soon` 窗口内的积分优先消耗，默认 7 天），按权重降序取 **Top-5 候选短名单**，再在短名单内加权抽签（等权重候选先随机打乱防惊群、LRU 兜底覆盖全部候选），兼顾积分多、闲置久、成功率高、快过期积分先用掉的账号
- **防惊群** — 跳过 100ms 内刚被选中的账号，多账号同时待命时不打爆同一台
- **在途租约** — 单账号最大在途请求数（`pool.max_in_flight`）限制并发占用，占满的号不参与选号，避免单号过载
- **账本择优** — 每次成功请求按 `usage.credit` 折算每千 token 单价记入 `(账号, 模型)` 账本，免费 / 便宜的账号优先；观测按 EMA 平滑、6 小时未更新即失效，成本随上游活动实时变化
- **账号级出站代理** — 每个账号可独立配置 http / https / socks5 代理（也可直连混用），出站请求从各自代理的出口 IP 发出，打散上游按 IP 聚合的风控（WAF 403 / 频控），详见[账号级出站代理](#账号级出站代理)

### 账号级出站代理

上游对同一出口 IP 上的多账号轮转有天然的风控聚合（同 IP 高频、同 IP 多账号是最明显的机器特征）。账号级代理让每个账号从**不同出口 IP** 出站，把这种聚合打散：

```bash
# 登录时给新账号指定代理（同时用于登录请求与后续网关请求，保持出口 IP 一致）
./login.sh --proxy=http://user:pass@127.0.0.1:1080
./login.sh --realm=global --proxy=socks5://127.0.0.1:1080
./login.sh --no-proxy          # 显式直连（覆盖既有账号的代理设置）
```

也可以直接手写 auth 文件（网关启动时加载，`auths/workbuddy-<uid>.json` 顶层）：

```jsonc
{
  "auth": { "accessToken": "...", "refreshToken": "...", "expiresAt": 0, "realm": "cn" },
  "account": { "uid": "..." },
  "proxy_url": "http://user:pass@127.0.0.1:1080",   // 支持 http / https / socks5
  "proxy_enabled": true                              // 省略且写了 proxy_url 时默认启用
}
```

行为约定：

- **账号级而非全局**：不同账号可走不同代理，也可直连混用；不配置 `proxy_url` 即直连（零回归）。
- **全链路生效**：chat / refresh / 签到 / 余额 / 模型探测 / 活动上报等**所有**账号级出站请求都走该代理，不只是聊天。
- **连接池按代理分层**：同一代理地址的账号共享连接池，不同代理各自独立；连接层加固参数（禁 h2 / TLS 握手超时 / keepalive 探测）对代理链路同样生效。
- **优雅降级**：代理地址非法（scheme 不支持 / 缺 host）时该账号回落直连并打一条 WARN，不会因为配错代理让账号不可用。
- **`/status` 透出**：每账号带脱敏后的 `proxy`（密码以 `xxxxx` 代替）与 `proxy_enabled`，便于排查代理抖动 / 封禁。

### 流量治理

- **分级熔断与冷却** — 429 软冷却（600s 起指数退避、封顶 `soft_rate_max`）、404 固定浅冷却、402 / 余额耗尽硬冷却至次日 04:00、连续失败熔断（`breaker_threshold` 触发后指数退避封顶 6h）
- **模型级限流独立冷却** — 模型作用域限流（`6004` 该模型用量超限 / `14003` 模型繁忙 / `14018` 该模型额度耗尽）只冷却触发调用的模型（`modelCooldowns`），切其他模型立即可用，**绝不**把整账号（含其它模型）一起冷却；`/status` 透出 `rate_limited_models` 台账。只有非模型作用域的 429 才走账号级软冷却。
- **状态持久化** — 池状态（积分 / 冷却 / 熔断 / 计数）本地原子落盘 `state.json`，可选镜像至 Upstash Redis，重启后择优恢复

### 请求链路

- **流式 + 非流式** — 出站强制 `stream:true`；SSE 帧按 OpenAI 规范白名单重建；非流式由本地聚合为单响应
- **DeepSeek 思维链注入** — 出站请求体注入 `thinking.type=enabled` + 默认档位，`reasoning_content` 多轮回填，`reasoning_effort` 按模型档位自动降级
- **系统提示词体系** — 默认透传客户端原始 system（`passthrough` 模式，缺省），仅自定义配置 `custom` 时网关用自有提示词替换客户端 system/developer（从源头消除模板句误报）；`passthrough` 模式遇拦截自动降级中性提示词重试
- **会话头族注入** — 出站携带官方客户端会话头族（`X-Conversation-Request-ID` 聚合主键 · `X-Conversation-ID` 透传 · B3 链路），轮转 / 重试 / 路径回退复用同键，后台按对话轮聚合不再碎片化（issue #35）
- **指纹脱敏** — 出站请求体黑名单指纹字段清洗（可开关），与提示词体系两层叠加

### 错误响应（OpenAI 兼容）

所有非 200 响应统一为标准 OpenAI error 对象，`message` 只放上游 `msg` / `displayMsg` 纯文本（不再内嵌整段上游 JSON），上游原始 `code` 与 `requestId` 通过 `X-Upstream-Code` / `X-Upstream-Request-Id` 响应头保留：

```json
{"error":{"message":"…","type":"…","param":null,"code":"…"}}
```

| 上游语义 | HTTP | error.type | error.code |
|---|---|---|---|
| `6004` / 429 限流 | 429 | `rate_limit_error` | `rate_limit_exceeded` |
| `11140` 账号风控 | 403 | `permission_error` | `account_restricted` |
| `11102` 模型不存在 | 404 | `invalid_request_error` | `model_not_found` |
| 请求参数错误（`11101` 等） | 400 | `invalid_request_error` | `invalid_request` |
| 网关无可用账号 / 上游故障 | 503 | `api_error` | `no_healthy_account` / `upstream_error` |

- 429 附 `Retry-After` / `X-RateLimit-Reset`（unix 秒）/ `X-RateLimit-Remaining: 0`，便于客户端自行退避
- `11102` 直接 404 fail-fast，不轮转（换号不会让不存在的模型出现）
- `11140` 文案明确为账号风控（`restricted due to unusual activity`）时，该账号立即硬冷却 6h 出池，避免同一账号被连续命中；内容审核语义的 `11140` 仍走连续计数，不误杀健康号

### Responses API 支持（`/v1/responses`）

面向 **Codex CLI** 等 Responses 协议客户端的原生端点（含 `/v1/responses/compact` 压缩）。上游只有 chat/completions 一种协议，因此该能力 = **网关边界的双向协议翻译**，翻译之外的主链路（选号、粘性、轮转、降级、成本记账、错误策略）与 `/v1/chat/completions` 完全共用，两协议共享同一套账号健康与计费语义。

请求方向（Responses → chat，出站发给上游）：

| Responses 入参 | 转换后 |
| --- | --- |
| `instructions` | 首条 `system` 消息 |
| `input`（字符串） | 单条 `user` 消息 |
| `input[]` · `message` 项 | 按 `role` 的消息；`input_text`/`output_text` 纯文本 parts 收敛为字符串 |
| `input[]` · `function_call` 项 | 追加到上一条 `assistant` 的 `tool_calls` |
| `input[]` · `function_call_output` 项 | `role=tool` 消息（`tool_call_id` = `call_id`） |
| `tools`（扁平） | chat 嵌套形态 `{type:function, function:{...}}`；非 `function` 类型（`web_search` 等）丢弃 |
| `tool_choice`（字符串 / `{type:function,name}`） | chat 形态（对象形式嵌套为 `function.name`） |
| `max_output_tokens` | `max_tokens`（0/null 视为未设置，不下发） |
| `reasoning.effort` | `reasoning_effort`（`none` → `off`，对齐上游档位表） |
| `text.format` | `response_format` |
| `stream` / `temperature` / `top_p` / `parallel_tool_calls` / `prompt_cache_key` 等 | 原样透传（`prompt_cache_key` 透传可命中上游前缀缓存，费用降约 17×） |

响应方向（chat → Responses）：

- **流式**：上游 chat 分片翻译为 Responses 事件链 `response.created` → `response.output_item.added` → `response.reasoning_summary_text.delta` / `response.output_text.delta` / `response.function_call_arguments.delta` → 对应 `*.done` → `response.output_item.done` → `response.completed`（逐项推进，每个 `output_index` 的事件不交错；上游 `: heartbeat` 注释行原样转发作保活，避免长思考期触发客户端流空闲超时）
- **非流式**：上游聚合结果翻译为 Responses 对象（`output[]` + `usage`）
- 思考内容进 `reasoning` 输出项（`summary[].type=summary_text`），正文进 `message` 输出项（`content[].type=output_text`），工具调用进 `function_call` 输出项（`call_id`/`name`/`arguments`）
- 工具参数**逐字符分片累积**成完整 JSON（上游实测逐字符下发，缺片即调用作废）
- `finish_reason=length` / `content_filter` → `status=incomplete` + `incomplete_details.reason`
- 上游错误帧 / 空流 → `response.failed`（错误 message 取上游 `msg` / `displayMsg` 纯文本；与 HTTP 错误共用上述标准 OpenAI error 信封）

**上下文压缩（`/v1/responses/compact`）**

非流式（unary）端点，用于**老版本 Codex** 的 Remote v1 协议兼容。请求体按官方 `ResponseCompactParams`
（`model` / `input` / `instructions` + 可选 `previous_response_id` / `tools` / `reasoning` 等）接收，响应为官方
`CompactedResponse`：`{id, object:"response.compaction", created_at, output[], usage}`，其中 `output` = 保留的用户消息列表 + 末尾一个 `compaction` 项。

- 上游调用：把 `input` 翻译成对话消息（同一套 Responses→chat 规则）+ `instructions` 作压缩指令（缺省时用内置压缩指令），丢弃 `tools`/`text`（压缩不应触发工具调用）→ 得到摘要文本
- **压缩项闭环**：官方该项里的 `encrypted_content` 是 OpenAI 加密密文（网关无法伪造/解开），本网关改用自研不透明载荷（base64 摘要 + 标签 + 版本）写入同一字段；客户端把它当不透明串原样保存并回传，下一次 `/v1/responses` 请求里由转换器解码并还原成一条带 `[Conversation summary …]` 前缀的上下文消息 → **压缩语义闭环，客户端无感**。非本网关的密文解不开时忽略该项而不报错
- `stream:true` 会被拒（400）：官方 compact 是非流式（codex-rs `IsStream()==false`），流式语义无定义

> 与官方差异：内容不是 OpenAI 可解的密文，因此该压缩项**不能跨 provider 交给真正的 OpenAI 服务端**（镜像切换场景的预期内限制）；其余行为与官方一致。
>
> 新版 Codex（0.157.1 实测）对 custom provider 走**本地压缩**（普通 `/v1/responses` + 摘要提示词），
> 不会调本端点；本端点主要为老版本客户端协议兼容而保留。

**已知限制**（有意不静默降级）：

- **无状态**：`previous_response_id` / `conversation` / `prompt` 依赖服务端保存会话，上游为无状态 chat。请求带全量 `input` 时忽略这些字段；仅当 `input` 缺失（真的只能依赖服务端历史）时返回 400，而不是静默丢上下文。

使用示例：

```bash
curl http://127.0.0.1:8787/v1/responses \
  -H "Authorization: Bearer $API_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"cn:glm-5.3-flash","instructions":"You are a coding agent.",
       "input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"读一下 README"}]}],
       "tools":[{"type":"function","name":"read_file","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}],
       "stream":true}'
```

### 定时积分任务

- **签到**（09 / 21 点）— 每日签到 + 余额查询，余额恢复自动解冻冷却账号
- **活跃地图**（10 点）— 对话事件连发上报点亮活跃地图与连登天数、解锁领养前置，补签卡保连登、连登档位兑换 + 抽奖、礼包/补偿领取，回读 streak 自检
- **猫猫旅行**（09 / 21 点）— 独立排程：领养 / 派出 / 领奖闭环推进
- **token 保活**（22 点）— 全账号刷新 token，session 失效连续 3 次才禁用
- **开学季任务**（12 点）— 任务点亮 + claim + 自动抽空抽奖余额，活动下线时自动跳过
- **夜猫子任务**（01 点）— 夜猫窗口（23:00–08:00 CST）内补一次 black_cat 任务

六类任务独立排程、独立开关（`schedule.*_enabled`），互不影响。

### 双域适配

- 同时适配**国内版（CN，`copilot.tencent.com` / `www.codebuddy.cn`）与国际版（Global，`www.workbuddy.ai`）**账号
- 共享同一账号池，由账号 `realm` 或请求模型名前缀（`cn:` / `global:`）决定路由；`global.enabled` 可一键锁死纯 CN 部署
- 国际版支持注册激活、地区完善、一次性 trial 加油包领取（`./trial.sh`）

### 辅助工具

- 积分日报：`./credit.sh`（美化 / `-json`，realm 感知双域）
- 手动签到：`./signin.sh`（批量、幂等不重复计）
- 领养联动 / 任务查询：`scripts/task_runner.py`（成长任务一体机，默认 dry-run）
- 个性化提示词：`prompt.file` 指向自定义提示词文件即整体替换内置默认

## 架构总览

```mermaid
flowchart LR
    Client["客户端 / SDK\nOpenAI 兼容请求"] --> H

    subgraph GWI["WorkBuddy2API 网关 :7863"]
        H["HTTP Handler\n鉴权 · 请求体上限 · 提示词改写 · 轮转"] --> P
        H --> S
        P["账号池\n四因子加权 · 熔断 · 冷却 · 租约"] --> U
        S["会话粘性路由"] -.绑定镜像.-> REDIS
        T["定时调度\n签到 09/21 · 旅行 09/21 · 活跃地图 10 · 保活 22\n开学季 12 · 夜猫子 01"] --> P
        U["上游 Client\nChatHTTP 流式 · 短 RPC"]
    end

    P -. "读凭证 (0600)" .-> AUTH[("auths/*.json")]
    P -. "状态镜像" .-> REDIS[("Upstash Redis\n可选")]
    U -->|"chat/completions (SSE)"| CB["CodeBuddy\ncopilot.tencent.com"]
    U -->|"billing / auth / growth"| CB
```

上游请求在出站前经历统一的改写管线（`internal/upstream/payload.go`）：强制 `stream:true`、`developer` 角色归一、tool_choice 归一、DeepSeek 思维链注入、`reasoning_effort` 档位降级、`reasoning_content` 回填、指纹脱敏。

## 快速开始

### 环境要求

- **Docker + Docker Compose**（推荐部署方式，镜像内已含 `app` 低权限用户与全部工具脚本）
- 一个或多个已注册的 CodeBuddy 账号，用于 OAuth 登录
- 宿主机 Go ≥ 1.22（仅源码构建时需要）

### Docker Compose 一键部署

```bash
git clone https://github.com/Sliverkiss/workbuddy2api.git
cd workbuddy2api
cp config.example.json config.json
```

编辑 `config.json`，**至少设置 `api_key`**（`留空 = 不鉴权`，公网部署务必设置）。示例中的 `test_key` 等均为占位符，`config.example.json` 不含任何真实密钥。

```bash
# 登录添加账号（重复执行可加多号）
./login.sh

# 需要时给账号配代理（可选；多账号各自出口 IP 可打散上游风控）
./login.sh --proxy=http://user:pass@127.0.0.1:1080

# 启动服务
docker compose up -d --build

# 健康检查（无可用账号时 503）；service 字段用于确认打到的是本网关
curl -s http://localhost:7863/healthz
# {"healthy":2,"total":3,"service":"workbuddy2api"}
```

`login.sh` 内置授权 URL 获取 + 浏览器登录 + token 轮询 + 首次签到 + `auths/workbuddy-<uid>.json` 落盘 + 容器重启，全程无 PKCE（state 由服务端签发）。账号池在容器启动时用 `auths/` 目录自动对齐，新增凭证文件即自动发现。

> **非 root 宿主用户注意**：`./login.sh` 以**当前宿主用户**落盘凭证（权限 0600），而容器内网关以 `app(uid 10001)` 读 + 回写（refresh / realm 补标识走 tmp+rename，需要目录写权限）。二者 uid 不同（例如 Linux 非 root 账号通常是 uid 1000）时容器读不到凭证文件，`/status` 账号数为 0——与 `./data` 卷的属主问题同源。登录后、启动前把目录属主交给 10001（root 或部署用户执行）：
>
> ```bash
> chown -R 10001:10001 ./auths
> ```
>
> 之后新增账号建议进**容器内**登录（`app` 自身落盘，属主即 10001，无需反复 chown；容器内无 docker CLI，完成后回宿主机重启）：
>
> ```bash
> docker compose exec -it wb2api bash -c './login.sh' && docker compose restart wb2api
> ```

### 源码构建

```bash
go build ./...
go vet ./...
go test ./...      # 完整测试套件
go run ./cmd/server -config config.json
```

构建二进制：

```bash
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o wb2api ./cmd/server
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o signin_bin ./cmd/signin
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o login ./cmd/login
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o credit ./cmd/credit
```

### 验证

```bash
# 模型列表
curl -s http://localhost:7863/v1/models -H "Authorization: Bearer your-api-key"

# 账号状态（汇总 + 每账号详情，disabled 账号透出 disabled_reason）
curl -s http://localhost:7863/status -H "Authorization: Bearer your-api-key"

# 流式聊天
curl -sN http://localhost:7863/v1/chat/completions \
  -H "Authorization: Bearer your-api-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"hi"}],"stream":true}'

# 非流式聊天（本地聚合）
curl -s http://localhost:7863/v1/chat/completions \
  -H "Authorization: Bearer your-api-key" \
  -H "Content-Type: application/json" \
  -d '{"model":"deepseek-v4-flash","messages":[{"role":"user","content":"hi"}],"stream":false}'
```

## 安全与合规

### 发布来源与合规边界

- **CI 自动打包**：GitHub Actions（`.github/workflows/build.yml`）每日定时 + push tag 触发多架构（amd64/arm64）构建，发布至 `ghcr.io`，同时输出 amd64 离线 `tar.gz` artifact 供 NAS / 离线环境使用；也可本地 `docker compose build` 自构建
- 登录 / 签到 / 积分工具：`./login.sh` / `./signin.sh` / `./credit.sh`
- **无产物校验和**：`go.sum` 仅约束 Go 模块依赖；Docker 镜像由本地 `docker compose build` 生成，未引用第三方镜像
- 上游 CodeBuddy 属第三方商业产品，本项目是其**非官方 OpenAI 兼容网关**；使用其账号做 API 网关涉及目标平台服务条款与账号风险，作者不对账号封禁、条款违约或使用结果负责

### 授权使用边界

- 仅限**本人授权账号**、本机 / 私有环境测试
- 不得共享、转售、违规分发，或用于违反目标平台条款的用途
- 遵守 CodeBuddy 平台服务条款与所在地法律
- 妥善保管 `auths/`（明文凭证）与网关端口

## 免责声明

本项目（包括但不限于代码、脚本、文档、配置示例及仓库内任何资源，下称「本项目内容」）**仅供个人学习与研究使用**。使用本项目表示您已阅读并接受本声明全部条款；如不同意，请立即停止使用并删除全部相关内容。

**1. 用途限制。** 本项目内容仅可用于个人学习、研究等非商业用途；请勿将本项目用于任何商业目的或牟利行为，请勿违反所属国家 / 地区 / 组织的任何法律法规。本项目不构成对任何软件、服务、平台的使用建议或授权。

**2. 账号与数据责任。** 本项目可能涉及个人账号凭证的获取、存储与使用。您应仅使用本人持有且已获授权的账号，自行确认相关平台的服务条款与允许范围，并自行承担使用、存储凭证（如 `auths/` 中的文件）及调用上游服务所产生的全部责任与风险。本项目不参与、不介入您与任何平台之间的契约关系。

**3. 内容与第三方界限。** 本项目内容中引用的第三方产品、服务、LOGO、图片、文案等，其权利均归各自权利人所有；本项目不保证此类内容的准确性、完整性、合法性，亦不代表支持或推荐任何第三方。如实存在侵权情形，请通过 Issues 告知，经核实后本项目会尽快处理。

**4. 无担保与风险自担。** 本项目内容按「现状」提供，不附带任何明示或默示的担保（包括但不限于适销性、特定用途适用性、准确性、不侵权等）。使用本项目（包括直接或间接）所产生的任何风险与后果（包括但不限于账号异常、数据丢失、服务中断、纠纷或损失），均由使用者自行承担，与本项目及其全部贡献者无关。

**5. 责任限定。** 在任何情况下，本项目及其作者、贡献者均不对任何直接、间接、偶然、特殊或后果性损害承担责任，无论该等损害是否基于合同、侵权或其他法律理论，即使已被告知发生该等损害的可能性。

**6. 修改与分发。** 基于本项目源代码进行的任何修改、衍生均系第三方自发行为，与本项目无关，相应后果由该第三方自行承担。本项目内所有资源文件，禁止任何公众号、自媒体进行任何形式的转载、发布。未经授权，任何组织或个人不得将本项目内容用于转载、发布或再分发。

**7. 条款变更。** 本项目保留随时修改、补充本声明的权利。修改后的声明自发布之日起生效，继续使用本项目即视为接受修订后的声明。本项目所有内容仅供学习和研究使用，请于学习研究完成后及时删除。

## ☕ Coffee

如果这个项目对你有帮助，欢迎请我喝杯咖啡～

<table>
  <tr>
    <td align="center"><b>💰 Solana</b></td>
    <td><code>AZAKF74rTu7UFVSNRzsKV4HHpTwarax6cG8KAh4fP5rQ</code></td>
  </tr>
  <tr>
    <td align="center"><b>💎 Ethereum</b></td>
    <td><code>0x1d418627aD6B043900CBE11fe439759bDF2b5170</code></td>
  </tr>
  <tr>
    <td align="center"><b>₿ Bitcoin</b></td>
    <td><code>bc1q9w7h4j9msyd9q6lhl0398n4s3g8h4vchpqvc2k</code></td>
  </tr>
</table>

## License

本项目采用 [MIT License](LICENSE) 开源协议。

- 在遵守 MIT License 前提下，允许使用、复制、修改、合并本项目源代码
- 再分发（源码或二进制形式）时，须保留原仓库的 MIT 版权声明与许可声明，并在 NOTICE 或 README 中注明原始出处 `https://github.com/Sliverkiss/workbuddy2api`
- 本项目不授予任何上游（CodeBuddy）接口或服务的权利；使用者仍需自行遵守上游服务条款
- 本项目的使用同时受上方**免责声明**约束；如免责声明与 MIT License 存在不一致，以免责声明为准
