package pool

import (
	"testing"

	"workbuddy2api/internal/auth"
)

// TestStatusExposesProxy 账号级代理在 /status 口径透出：启用代理的账号带脱敏地址 +
// proxy_enabled=true；直连账号两字段均缺省（omitempty，零回归）。
func TestStatusExposesProxy(t *testing.T) {
	p := New("")
	p.Add(&auth.Auth{UID: "proxied", ProxyURL: "http://user:secret@127.0.0.1:8080", ProxyEnabled: true})
	p.Add(&auth.Auth{UID: "direct"})
	p.Add(&auth.Auth{UID: "off", ProxyURL: "socks5://h:1080", ProxyEnabled: false})

	st, ok := p.Status("proxied")
	if !ok {
		t.Fatal("proxied not found")
	}
	if !st.ProxyEnabled {
		t.Error("proxied ProxyEnabled=false want true")
	}
	if st.Proxy != "http://user:xxxxx@127.0.0.1:8080" {
		t.Errorf("proxied Proxy=%q want 脱敏地址（密码 xxxxx）", st.Proxy)
	}

	st, _ = p.Status("direct")
	if st.Proxy != "" || st.ProxyEnabled {
		t.Errorf("direct 不应透出代理字段: proxy=%q enabled=%v", st.Proxy, st.ProxyEnabled)
	}

	st, _ = p.Status("off")
	if st.ProxyEnabled {
		t.Error("off（显式关闭）ProxyEnabled=true want false")
	}
}
