package pool

// watch_test.go —— auths/ 目录轮询热加载（watch.go）的守卫。
//
// 背景：manager 的封禁账号自动移除会删 auth 文件；上游只在启动时 LoadDir，
// 不重启进程账号就不出池。watch 起来之后「删文件 → 5 秒内从池消失；加文件 →
// 5 秒内入池」，不再需要 reload 进程（换 pid / 掀在途请求 / 探针重挂丢数）。

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"workbuddy2api/internal/auth"
)

func writeWatchAuthFile(t *testing.T, dir, name, uid, token string) string {
	t.Helper()
	doc := map[string]any{
		"auth": map[string]any{
			"accessToken":  token,
			"refreshToken": "rt-" + token,
			"expiresAt":    time.Now().Add(time.Hour).Unix(),
			"domain":       "www.workbuddy.cn",
			"realm":        "cn",
		},
		"account": map[string]any{"uid": uid, "nickname": "n-" + uid},
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal auth: %v", err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatalf("write auth: %v", err)
	}
	return p
}

func waitWatch(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

// 指纹必须随增 / 删 / 改变化（文件同名同大小也要能被 mtime 区分）。
func TestAuthDirFingerprintDetectsChanges(t *testing.T) {
	dir := t.TempDir()
	f0 := AuthDirFingerprint(dir)
	path := writeWatchAuthFile(t, dir, "workbuddy-u1.json", "uid-1", "tok1")
	f1 := AuthDirFingerprint(dir)
	if f1 == f0 {
		t.Fatal("新增文件后指纹未变")
	}
	// 同名改内容（大小可能相同 → 靠 mtime）
	time.Sleep(2 * time.Millisecond)
	writeWatchAuthFile(t, dir, "workbuddy-u1.json", "uid-1", "tokX")
	f2 := AuthDirFingerprint(dir)
	if f2 == f1 {
		t.Fatal("改写文件后指纹未变")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if AuthDirFingerprint(dir) == f2 {
		t.Fatal("删除文件后指纹未变")
	}
}

// 删文件 → 账号从池里消失；加文件 → 账号入池。全程不重启进程。
func TestWatchAuthsRemovesAndAdds(t *testing.T) {
	dir := t.TempDir()
	stateFile := filepath.Join(dir, "state.json")
	p := New(stateFile)
	defer p.Close()

	path1 := writeWatchAuthFile(t, dir, "workbuddy-u1.json", "uid-1", "tok1")
	auths, err := auth.LoadDir(dir)
	if err != nil || len(auths) != 1 {
		t.Fatalf("LoadDir: auths=%d err=%v", len(auths), err)
	}
	p.SyncToDir(auths)

	stop := WatchAuths(dir, p, 10*time.Millisecond, func(string, ...any) {})
	defer stop()

	// 加账号
	writeWatchAuthFile(t, dir, "workbuddy-u2.json", "uid-2", "tok2")
	waitWatch(t, "新增账号入池", func() bool {
		_, ok := p.Status("uid-2")
		return ok
	})

	// 删账号（manager 的封禁账号自动移除就是删这个文件）
	if err := os.Remove(path1); err != nil {
		t.Fatal(err)
	}
	waitWatch(t, "被删账号出池", func() bool {
		_, ok := p.Status("uid-1")
		return !ok
	})
	fmt.Println("watch ok")

	// uid-2 仍在池里（删一个不能把整个池子清空）
	if _, ok := p.Status("uid-2"); !ok {
		t.Fatal("删 uid-1 后 uid-2 丢出池")
	}
}
