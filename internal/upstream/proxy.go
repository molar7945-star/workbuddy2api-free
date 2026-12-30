// proxy.go 账号级出站代理：每个账号可配置独立代理（http/https/socks5），出站请求
// 从该代理的出口 IP 发出，规避上游按 IP 聚合的风控（WAF 403 / 频控）——同 IP 多账号
// 轮转是机器特征，多出口 IP 能把它打散。
//
// 设计要点：
//   - 代理是**账号级**设置（auth 文件的 proxy_url/proxy_enabled），不是全局配置：
//     不同账号可以走不同代理，也可以直连混用。
//   - 按代理地址缓存 client（proxyPool）：同地址的多个账号共享连接池，不重复建连；
//     不同地址各自独立池（一个账号的代理抖动不牵连其他代理）。
//   - 连接层参数复用 newTransport()（禁 h2 / TLS 握手超时 / 短 keepalive），代理只
//     替换拨号目标，不改变加固策略。
//   - 代理 URL 非法时**直连兜底**并告警一次（负缓存），绝不因配置错误让账号不可用。
package upstream

import (
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"workbuddy2api/internal/auth"
	"workbuddy2api/internal/logfmt"
)

// proxyClients 同一代理地址共享的 client 组合：短 RPC（HTTP，有总时长）与聊天
// SSE（ChatHTTP，无总时长，首字节由 ResponseHeaderTimeout 约束）两个入口共用同一个
// *http.Transport 实例，连接池不重复——与 New() 里 HTTP/ChatHTTP 的共享模式一致。
type proxyClients struct {
	http *http.Client
	chat *http.Client
}

// defaultShortTimeout 兜底短 RPC 总时长，仅当 Client.HTTP 缺失/未设时使用
// （测试里手工构造 Client 可能只填部分字段）。
const defaultShortTimeout = 120 * time.Second

// proxyClientsFor 返回该账号专属的代理 client 组合；账号未启用代理 / 代理地址非法时
// 返回 nil（调用方回落共享直连 client）。
//
// 缓存键 = 规范化后的代理地址：首访构建 Transport 失败时写入 nil 负缓存，
// 后续请求直接直连、不再重复告警（避免每个请求刷一条 WARN）。
func (c *Client) proxyClientsFor(a *auth.Auth) *proxyClients {
	if !a.UseProxy() {
		return nil
	}
	key := strings.TrimSpace(a.ProxyURL)
	c.proxyMu.Lock()
	defer c.proxyMu.Unlock()
	if c.proxyPool == nil {
		c.proxyPool = make(map[string]*proxyClients)
	}
	if cs, ok := c.proxyPool[key]; ok {
		return cs // 可能为 nil：非法代理负缓存，直连兜底
	}
	tr, err := c.newProxiedTransport(key)
	if err != nil {
		log.Printf("WARN: [upstream] uid=%s 代理 %q 不可用，回落直连: %v",
			logfmt.UID8(a.UID), auth.RedactURL(key), err)
		c.proxyPool[key] = nil
		return nil
	}
	shortTimeout := defaultShortTimeout
	if c.HTTP != nil && c.HTTP.Timeout > 0 {
		shortTimeout = c.HTTP.Timeout
	}
	cs := &proxyClients{
		http: &http.Client{Timeout: shortTimeout, Transport: tr},
		chat: &http.Client{Timeout: 0, Transport: tr},
	}
	c.proxyPool[key] = cs
	return cs
}

// httpClientFor 返回该账号适用的短 RPC client：启用代理 → 代理专属 client，
// 否则共享 HTTP client（直连）。nil 账号安全（回落共享，零回归）。
func (c *Client) httpClientFor(a *auth.Auth) *http.Client {
	if cs := c.proxyClientsFor(a); cs != nil {
		return cs.http
	}
	return c.HTTP
}

// chatClientFor 返回该账号适用的聊天 SSE client（语义同 httpClientFor，
// Timeout=0：长流不设总时长）。
func (c *Client) chatClientFor(a *auth.Auth) *http.Client {
	if cs := c.proxyClientsFor(a); cs != nil {
		return cs.chat
	}
	return c.chatHTTP()
}

// newProxiedTransport 构造只替换拨号目标的出站 Transport：连接层加固参数全部走
// newTransport()（单一事实来源），仅追加 Proxy。ResponseHeaderTimeout 对齐 Client
// 生效值（main 从 config 注入；未注入时保留 newTransport 的内置默认）。
func (c *Client) newProxiedTransport(proxyURL string) (*http.Transport, error) {
	u, err := url.Parse(strings.TrimSpace(proxyURL))
	if err != nil {
		return nil, err
	}
	if u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("proxy url needs scheme and host")
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("unsupported proxy scheme %q (want http/https/socks5)", u.Scheme)
	}
	tr := newTransport()
	tr.Proxy = http.ProxyURL(u)
	if c.HeaderTimeout > 0 {
		tr.ResponseHeaderTimeout = c.HeaderTimeout
	}
	return tr, nil
}
