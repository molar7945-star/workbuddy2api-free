package main

import (
	"bytes"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

// TestParseLoginArgs 覆盖全局 flag 解析：--realm（等号/分离式/缺省 cn/非法报错/大小写归一）、
// --proxy（等号/分离式/--no-proxy 显式直连）、以及剥离 flag 后剩余参数保持相对顺序。
func TestParseLoginArgs(t *testing.T) {
	cases := []struct {
		name      string
		args      []string
		wantRealm string
		wantProxy string
		wantRest  []string
		wantErr   bool
	}{
		{name: "缺省 cn 无代理", args: []string{"url"}, wantRealm: "cn", wantProxy: "", wantRest: []string{"url"}},
		{name: "等号 global 在前", args: []string{"--realm=global", "url"}, wantRealm: "global", wantRest: []string{"url"}},
		{name: "等号 cn 在后", args: []string{"poll", "--realm=cn"}, wantRealm: "cn", wantRest: []string{"poll"}},
		{name: "分离式 global", args: []string{"--realm", "global", "url"}, wantRealm: "global", wantRest: []string{"url"}},
		{name: "非法值报错", args: []string{"--realm=foo", "url"}, wantErr: true},
		{name: "分离式缺值报错", args: []string{"--realm", "url"}, wantErr: true},
		{name: "大小写归一", args: []string{"--realm=GLOBAL", "url"}, wantRealm: "global", wantRest: []string{"url"}},
		{name: "proxy 等号", args: []string{"--proxy=http://u:p@h:8080", "url"}, wantRealm: "cn", wantProxy: "http://u:p@h:8080", wantRest: []string{"url"}},
		{name: "proxy 分离式", args: []string{"--proxy", "socks5://h:1080", "poll"}, wantRealm: "cn", wantProxy: "socks5://h:1080", wantRest: []string{"poll"}},
		{name: "proxy 缺值报错", args: []string{"--proxy"}, wantErr: true},
		{name: "no-proxy 清空", args: []string{"--proxy=http://h:1", "--no-proxy", "url"}, wantRealm: "cn", wantProxy: "", wantRest: []string{"url"}},
		{name: "realm+proxy 混排", args: []string{"--proxy=http://h:1", "--realm=global", "url"}, wantRealm: "global", wantProxy: "http://h:1", wantRest: []string{"url"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			realm, proxy, rest, err := parseLoginArgs(c.args)
			if c.wantErr {
				if err == nil {
					t.Fatalf("parseLoginArgs(%v) err=nil, want error", c.args)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseLoginArgs(%v) err=%v", c.args, err)
			}
			if realm != c.wantRealm {
				t.Errorf("realm=%q want %q", realm, c.wantRealm)
			}
			if proxy != c.wantProxy {
				t.Errorf("proxy=%q want %q", proxy, c.wantProxy)
			}
			if !reflect.DeepEqual(rest, c.wantRest) {
				t.Errorf("rest=%v want %v", rest, c.wantRest)
			}
		})
	}
}

// TestLoginHTTPClient 登录流程 client 构造：空 proxy → 标准库默认 Transport（零回归）；
// 合法 http/socks5 → 注入 Proxy；非法 scheme/URL → 报错（登录前 fail fast）。
func TestLoginHTTPClient(t *testing.T) {
	c, err := loginHTTPClient("")
	if err != nil || c.Transport != nil {
		t.Fatalf("empty proxy: client=%+v err=%v want default transport", c, err)
	}
	for _, ok := range []string{"http://u:p@127.0.0.1:8080", "https://127.0.0.1:8080", "socks5://127.0.0.1:1080"} {
		c, err := loginHTTPClient(ok)
		if err != nil {
			t.Fatalf("proxy %q: %v", ok, err)
		}
		tr, isTr := c.Transport.(*http.Transport)
		if !isTr || tr.Proxy == nil {
			t.Fatalf("proxy %q: transport=%T proxy=%v want *http.Transport with Proxy", ok, c.Transport, tr)
		}
	}
	for _, bad := range []string{"ftp://h:1", "://nope", "not-a-url"} {
		if _, err := loginHTTPClient(bad); err == nil {
			t.Errorf("proxy %q: want error", bad)
		}
	}
}

// TestResolveRealmInput 覆盖交互式选域的输入→realm 映射（login.sh 交互分支的核心决策）：
// "1"/"cn"/""（回车默认）→ cn；"2"/"global" → global；大小写不敏感；非法 → ("",false)。
func TestResolveRealmInput(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{input: "1", want: "cn"},
		{input: "cn", want: "cn"},
		{input: "CN", want: "cn"},
		{input: "", want: "cn"}, // 回车默认
		{input: "2", want: "global"},
		{input: "global", want: "global"},
		{input: "GLOBAL", want: "global"},
	}
	for _, c := range cases {
		got, ok := resolveRealmInput(c.input)
		if !ok {
			t.Errorf("resolveRealmInput(%q) ok=false want true", c.input)
			continue
		}
		if got != c.want {
			t.Errorf("resolveRealmInput(%q)=%q want %q", c.input, got, c.want)
		}
	}
	// 非法输入 → (false)。
	for _, bad := range []string{"3", "cnn", "globalx", "foo"} {
		if got, ok := resolveRealmInput(bad); ok {
			t.Errorf("resolveRealmInput(%q)=(%q,true) want (_,false)", bad, got)
		}
	}
}

// TestPromptRealm 覆盖 promptRealm 的 I/O 行为（out 将接 os.Stderr，stdout 只出 realm）：
//
//	1 / 2 / 回车默认 → 分别输出来 cn / global / cn；均打印"选择登录版本"提示；
//	非法输入 → 警告并回落 cn；EOF（非交互直接管道）→ 回落 cn。
func TestPromptRealm(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		want     string
		wantHint bool // 输出中出现"选择登录版本"提示
	}{
		{name: "选 cn", input: "1\n", want: "cn", wantHint: true},
		{name: "选 global", input: "2\n", want: "global", wantHint: true},
		{name: "回车默认 cn", input: "\n", want: "cn", wantHint: true},
		{name: "非法回落 cn", input: "foo\n", want: "cn", wantHint: true},
		{name: "EOF 回落 cn", input: "", want: "cn", wantHint: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var out bytes.Buffer
			got := promptRealm(strings.NewReader(c.input), &out)
			if got != c.want {
				t.Errorf("promptRealm(%q)=%q want %q", c.input, got, c.want)
			}
			if c.wantHint && !strings.Contains(out.String(), "选择登录版本") {
				t.Errorf("prompt should contain '选择登录版本', got %q", out.String())
			}
		})
	}
}

// TestRealmSubcommandSelection 通过命令形式验证 realm 子命令（login.sh 交互分支调用）：
// 子命令剥离 --realm，剩余参数为首个 "realm"。
func TestRealmSubcommandSelection(t *testing.T) {
	realm, _, rest, err := parseLoginArgs([]string{"realm"})
	if err != nil {
		t.Fatalf("parseLoginArgs(realm) err=%v", err)
	}
	if realm != "cn" {
		t.Errorf("realm default=%q want cn", realm)
	}
	if len(rest) != 1 || rest[0] != "realm" {
		t.Errorf("rest=%v want [realm]", rest)
	}
}

// TestBuildLoginOutputRealmAlwaysSet 登录产物（login.sh 据此落盘 auth 文件）恒含 realm 键：
// 显式 --realm 优先，缺省时按 domain 推断（echo 出的 global 账号即便未显式指定也带 global）。
// 这是「登录落盘永远带 realm 标识」契约的测试载体。
func TestBuildLoginOutputRealmAlwaysSet(t *testing.T) {
	tok := struct {
		AccessToken  string `json:"accessToken"`
		RefreshToken string `json:"refreshToken"`
		ExpiresIn    int64  `json:"expiresIn"`
		Domain       string `json:"domain"`
	}{AccessToken: "at", RefreshToken: "rt", ExpiresIn: 3600, Domain: "www.codebuddy.cn"}
	acct := struct {
		UID          string `json:"uid"`
		EnterpriseID string `json:"enterpriseId"`
		Nickname     string `json:"nickname"`
	}{UID: "u1", Nickname: "n1"}

	cases := []struct {
		name     string
		realm    string
		domain   string
		wantRealm string
	}{
		{name: "显式 global 优先", realm: "global", domain: "www.codebuddy.cn", wantRealm: "global"},
		{name: "显式 cn 优先", realm: "cn", domain: "www.workbuddy.ai", wantRealm: "cn"},
		{name: "缺省按 domain 推断 global", realm: "", domain: "www.workbuddy.ai", wantRealm: "global"},
		{name: "缺省空 domain 回落 cn", realm: "", domain: "", wantRealm: "cn"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tok.Domain = c.domain
			out := buildLoginOutput(tok, c.realm, acct)
			m, ok := out["realm"].(string)
			if !ok {
				t.Fatalf("missing realm key in login output: %v", out)
			}
			if m != c.wantRealm {
				t.Errorf("realm=%q want %q", m, c.wantRealm)
			}
		})
	}
}
