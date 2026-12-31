package pool

// watch.go —— auths/ 目录轮询热加载。
//
// 为什么需要它：上游只在启动时 auth.LoadDir 扫一次 auths/，之后没有任何目录监听。
// 于是 manager 的「封禁账号自动移除」删掉 auth 文件后，账号仍留在内存池里；要让
// 它从池里消失只能重启进程（manager 的 reload = pkill + 重启），代价是换 pid、
// 在途请求受扰、宿主 eBPF 探针还得重挂丢数。
//
// 这里补一个 5 秒轮询：算「文件名 + size + mtime」的指纹，变了就重新 LoadDir +
// SyncToDir（新账号入池、删掉文件的账号剔除，状态保留逻辑都在 SyncToDir 里）。
// 与上游后续版本的 watch.go 语义一致（那边也是轮询目录指纹）。
//
// 注意：SyncToDir 同时处理增/删/换（upsert 只换凭证保留冷却等状态），所以这里只
// 需要「指纹变了就整目录重载」，不做逐文件 diff——口径单一，不会出现「加了新号
// 没事、删了老号没生效」这种半边热加载。

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"sync"
	"time"

	"workbuddy2api/internal/auth"
)

// AuthDirFingerprint 对 dir 下 workbuddy*.json 的文件清单算指纹（名字 + size + mtime）。
// 单独拆出来是为了让单测直接验证「文件增删改会改变指纹」。
func AuthDirFingerprint(dir string) string {
	files, err := auth.LoadAuthFiles(dir)
	if err != nil {
		return "err:" + err.Error()
	}
	h := sha256.New()
	for _, f := range files {
		st, err := os.Stat(f)
		if err != nil {
			continue
		}
		fmt.Fprintf(h, "%s|%d|%d\n", f, st.Size(), st.ModTime().UnixNano())
	}
	return hex.EncodeToString(h.Sum(nil))
}

// WatchAuths 起一个后台轮询：auths 目录变了就同步账号池。返回 stop 函数。
//
// interval <= 0 时调用方不应调用（配置里 0 = 关闭热加载）；logf 传 nil 时静默。
func WatchAuths(dir string, p *Pool, interval time.Duration, logf func(format string, args ...any)) (stop func()) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	done := make(chan struct{})
	var once sync.Once
	stop = func() { once.Do(func() { close(done) }) }

	go func() {
		last := AuthDirFingerprint(dir)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				fp := AuthDirFingerprint(dir)
				if fp == last {
					continue
				}
				auths, err := auth.LoadDir(dir)
				if err != nil {
					// 不更新 last：下一轮指纹仍不同，会继续重试
					logf("WARN: [watch] reload %s: %v", dir, err)
					continue
				}
				p.SyncToDir(auths)
				last = fp
				logf("[watch] auths changed → reloaded %d account(s) from %s", len(auths), dir)
			}
		}
	}()
	return stop
}
