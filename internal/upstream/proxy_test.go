package upstream

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"workbuddy2api/internal/auth"
)

// proxyAccount 构造启用代理的账号（代理地址作为参数），便于表驱动。
func proxyAccount(url string) *auth.Auth {
	return &auth.Auth{AccessToken: "at", UID: "u-proxy", ProxyURL: url, ProxyEnabled: true}
}

// TestProxyClientsForSelection 选路：无代理账号回落共享 client；启用代理的账号拿到
// 专属 client（同地址缓存复用、不同地址各自独立）；nil 账号安全。
func TestProxyClientsForSelection(t *testing.T) {
	c := New()
	direct := &auth.Auth{AccessToken: "at", UID: "u-direct"}

	if got := c.httpClientFor(direct); got != c.HTTP {
		t.Error("无代理账号应回落共享 HTTP client")
	}
	if got := c.chatClientFor(direct); got != c.ChatHTTP {
		t.Error("无代理账号应回落共享 ChatHTTP client")
	}
	if got := c.httpClientFor(nil); got != c.HTTP {
		t.Error("nil 账号应回落共享 HTTP client")
	}

	// 显式关闭但保留地址：也是直连。
	off := &auth.Auth{AccessToken: "at", UID: "u-off", ProxyURL: "http://h:1", ProxyEnabled: false}
	if got := c.httpClientFor(off); got != c.HTTP {
		t.Error("proxy_enabled=false 应直连（回落共享 client）")
	}

	a := proxyAccount("http://user:pw@127.0.0.1:3128")
	p1 := c.httpClientFor(a)
	if p1 == nil || p1 == c.HTTP {
		t.Fatal("启用代理应返回专属 client")
	}
	if p1.Transport == c.HTTP.Transport {
		t.Error("代理 client 不应复用共享 Transport 实例")
	}
	if got := c.httpClientFor(a); got != p1 {
		t.Error("同代理地址应缓存复用 client 实例")
	}
	// 同代理的 chat client 与 http client 共享同一个 Transport（连接池不重复）。
	pc := c.chatClientFor(a)
	if pc == nil || pc == c.ChatHTTP {
		t.Fatal("启用代理应返回专属 chat client")
	}
	if pc.Transport != p1.Transport {
		t.Error("同一代理的 http/chat client 应共享 Transport")
	}
	if pc.Timeout != 0 || p1.Timeout != c.HTTP.Timeout {
		t.Errorf("超时口径错：chat=%v http=%v want chat=0 http=%v", pc.Timeout, p1.Timeout, c.HTTP.Timeout)
	}

	// 不同地址 → 不同 client 与不同 Transport。
	b := proxyAccount("socks5://127.0.0.1:1080")
	p2 := c.httpClientFor(b)
	if p2 == p1 || p2.Transport == p1.Transport {
		t.Error("不同代理地址应各自独立 client/Transport")
	}
}

// TestProxyClientsForConcurrent 并发首访同一代理只应建一份 client（-race 下验证
// 锁与缓存，无重复建连/无数据竞争）。
func TestProxyClientsForConcurrent(t *testing.T) {
	c := New()
	a := proxyAccount("http://127.0.0.1:3128")
	const n = 32
	got := make(chan *http.Client, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got <- c.httpClientFor(a)
		}()
	}
	wg.Wait()
	close(got)
	first := <-got
	for cl := range got {
		if cl != first {
			t.Fatalf("并发首访应共享同一 client，got=%p want=%p", cl, first)
		}
	}
	c.proxyMu.Lock()
	pools := len(c.proxyPool)
	c.proxyMu.Unlock()
	if pools != 1 {
		t.Errorf("proxyPool 条目数=%d want 1", pools)
	}
}

// TestProxyInvalidFallsBack 非法代理必须直连兜底，且负缓存（不重复建 Transport）。
func TestProxyInvalidFallsBack(t *testing.T) {
	c := New()
	for _, bad := range []string{"://nope", "ftp://h:1", "not-a-url", "http://"} {
		a := proxyAccount(bad)
		if got := c.httpClientFor(a); got != c.HTTP {
			t.Errorf("非法代理 %q 应直连兜底，got=%v", bad, got)
		}
		// 负缓存：映射中存在该键且值为 nil。
		c.proxyMu.Lock()
		cs, ok := c.proxyPool[bad]
		c.proxyMu.Unlock()
		if !ok || cs != nil {
			t.Errorf("非法代理 %q 应写入 nil 负缓存，ok=%v cs=%v", bad, ok, cs)
		}
	}
}

// TestNewProxiedTransportParams 代理 Transport 保留连接层加固参数，仅替换拨号目标；
// 并继承 Client.HeaderTimeout；非法 scheme/host 报错。
func TestNewProxiedTransportParams(t *testing.T) {
	c := New()
	c.HeaderTimeout = 42 * time.Second
	tr, err := c.newProxiedTransport("http://user:pw@h:8080")
	if err != nil {
		t.Fatalf("http proxy: %v", err)
	}
	if tr.Proxy == nil {
		t.Fatal("Proxy 未设置")
	}
	if tr.DialContext == nil || tr.TLSNextProto == nil {
		t.Errorf("代理 Transport 应保留 newTransport 的加固参数: %+v", tr)
	}
	if tr.MaxIdleConnsPerHost != maxIdleConnsPerHost || tr.MaxIdleConns != maxIdleConns {
		t.Errorf("连接池容量应继承: perHost=%d max=%d", tr.MaxIdleConnsPerHost, tr.MaxIdleConns)
	}
	if tr.ResponseHeaderTimeout != 42*time.Second {
		t.Errorf("ResponseHeaderTimeout=%v want 42s（继承 Client.HeaderTimeout）", tr.ResponseHeaderTimeout)
	}
	if tr.IdleConnTimeout != idleConnTimeout {
		t.Errorf("IdleConnTimeout=%v want %v", tr.IdleConnTimeout, idleConnTimeout)
	}
	for _, ok := range []string{"https://h:8080", "socks5://h:1080", "socks5h://h:1080"} {
		if _, err := c.newProxiedTransport(ok); err != nil {
			t.Errorf("合法代理 %q 报错: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "ftp://h:1", "://x", "just-a-host"} {
		if _, err := c.newProxiedTransport(bad); err == nil {
			t.Errorf("非法代理 %q 应报错", bad)
		}
	}
	// 未设 HeaderTimeout 时保留 newTransport 内置默认（不误降级）。
	c2 := New()
	tr2, err := c2.newProxiedTransport("http://h:1")
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}
	if tr2.ResponseHeaderTimeout != responseHeaderTimeout {
		t.Errorf("缺 HeaderTimeout 应保留内置默认 %v, got %v", responseHeaderTimeout, tr2.ResponseHeaderTimeout)
	}
}

// TestDoJSONThroughProxy 端到端：doJSON 走账号代理，代理服务器确实看到该请求
// （非 TLS 目标的 HTTP 代理收到 absolute-URI），业务信封正确解码。
func TestDoJSONThroughProxy(t *testing.T) {
	var gotURI, gotHost string
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotURI = r.RequestURI
		gotHost = r.URL.Host
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"code":0,"data":{"ok":true}}`)
	}))
	defer proxy.Close()

	c := New()
	a := proxyAccount(proxy.URL)

	req, err := http.NewRequest(http.MethodGet, "http://upstream.invalid/v2/plugin/login/account", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	data, err := c.doJSON(a, req)
	if err != nil {
		t.Fatalf("doJSON via proxy: %v", err)
	}
	var out struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal(data, &out); err != nil || !out.OK {
		t.Fatalf("envelope: data=%s err=%v", data, err)
	}
	if gotHost != "upstream.invalid" {
		t.Errorf("代理未收到目标请求：host=%q uri=%q", gotHost, gotURI)
	}
}
