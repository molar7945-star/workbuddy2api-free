package auth

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// TestParseProxyFlat 扁平形 proxy 键解析：只配 proxy_url 视为启用（简写）；
// 显式 proxy_enabled=false 则关闭（保留地址但不走代理）。
func TestParseProxyFlat(t *testing.T) {
	onlyURL := []byte(`{"accessToken":"at","uid":"u1","proxy_url":"http://user:pw@127.0.0.1:8080"}`)
	a, err := Parse(onlyURL)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if a.ProxyURL != "http://user:pw@127.0.0.1:8080" {
		t.Errorf("ProxyURL=%q", a.ProxyURL)
	}
	if !a.ProxyEnabled || !a.UseProxy() {
		t.Errorf("只配 proxy_url 应默认启用: enabled=%v use=%v", a.ProxyEnabled, a.UseProxy())
	}

	disabled := []byte(`{"accessToken":"at","uid":"u1","proxy_url":"socks5://h:1080","proxy_enabled":false}`)
	a, err = Parse(disabled)
	if err != nil {
		t.Fatalf("parse disabled: %v", err)
	}
	if a.UseProxy() {
		t.Errorf("显式 proxy_enabled=false 不应走代理: %+v", a)
	}
	if a.ProxyURL != "socks5://h:1080" {
		t.Errorf("显式 false 时地址应保留: %q", a.ProxyURL)
	}
}

// TestParseProxyNested 嵌套形（插件 OAuth 输出）顶层 proxy 键同样生效。
func TestParseProxyNested(t *testing.T) {
	raw := []byte(`{"auth":{"accessToken":"at","refreshToken":"rt"},"account":{"uid":"u1"},"proxy_url":"http://h:3128","proxy_enabled":true}`)
	a, err := Parse(raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if !a.UseProxy() || a.ProxyURL != "http://h:3128" {
		t.Errorf("nested proxy: %+v", a)
	}
}

// TestParseProxyAbsent 无 proxy 键 → 直连（零回归）。
func TestParseProxyAbsent(t *testing.T) {
	a, err := Parse([]byte(`{"accessToken":"at","uid":"u1"}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if a.UseProxy() || a.ProxyURL != "" || a.ProxyEnabled {
		t.Errorf("无代理键应直连: %+v", a)
	}
}

// TestUseProxyNilAndEmpty nil 账号与空地址安全（upstream 侧会传 nil）。
func TestUseProxyNilAndEmpty(t *testing.T) {
	var a *Auth
	if a.UseProxy() {
		t.Error("nil Auth 不应走代理")
	}
	if a.ProxyDisplay() != "" {
		t.Errorf("nil Auth ProxyDisplay=%q", a.ProxyDisplay())
	}
	b := &Auth{ProxyEnabled: true} // 开关开但无地址
	if b.UseProxy() {
		t.Error("无地址时不应走代理")
	}
}

// TestSaveAtomicPreservesProxy refresh 走 SaveAtomic 写回时不得丢代理设置。
func TestSaveAtomicPreservesProxy(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "workbuddy-u1.json")
	a := &Auth{AccessToken: "at", RefreshToken: "rt", UID: "u1",
		ProxyURL: "http://user:pw@h:8080", ProxyEnabled: true, FilePath: fp}
	if err := a.SaveAtomic(); err != nil {
		t.Fatalf("save: %v", err)
	}
	raw, err := os.ReadFile(fp)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if doc["proxy_url"] != "http://user:pw@h:8080" || doc["proxy_enabled"] != true {
		t.Errorf("落盘 proxy 键丢失: %v", doc)
	}
	b, err := Parse(raw)
	if err != nil {
		t.Fatalf("reparse: %v", err)
	}
	if !b.UseProxy() || b.ProxyURL != a.ProxyURL {
		t.Errorf("roundtrip proxy: %+v", b)
	}
}

// TestSaveAtomicOmitsProxyWhenUnset 无代理账号不引入空键（与 device_token 同口径）。
func TestSaveAtomicOmitsProxyWhenUnset(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "workbuddy-u2.json")
	a := &Auth{AccessToken: "at", UID: "u2", FilePath: fp}
	if err := a.SaveAtomic(); err != nil {
		t.Fatalf("save: %v", err)
	}
	raw, _ := os.ReadFile(fp)
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, ok := doc["proxy_url"]; ok {
		t.Errorf("无代理不应写 proxy_url: %v", doc)
	}
	if _, ok := doc["proxy_enabled"]; ok {
		t.Errorf("无代理不应写 proxy_enabled: %v", doc)
	}
}

// TestProxyDisplay 脱敏：密码替换为 ***，用户名/host/scheme 保留；不可解析原样返回。
func TestProxyDisplay(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"http://user:secret@h:8080", "http://user:xxxxx@h:8080"},
		{"http://user@h:8080", "http://user@h:8080"}, // 无密码不改造
		{"socks5://h:1080", "socks5://h:1080"},
		{"", ""},
		{"not a url", "not a url"}, // 不可解析：原样（暴露配置错误）
		{"http://", "http://"},     // 缺 host：原样
	}
	for _, c := range cases {
		if got := RedactURL(c.in); got != c.want {
			t.Errorf("RedactURL(%q)=%q want %q", c.in, got, c.want)
		}
	}
	if got := (&Auth{ProxyURL: "http://u:p@h:9"}).ProxyDisplay(); got != "http://u:xxxxx@h:9" {
		t.Errorf("ProxyDisplay=%q", got)
	}
}
