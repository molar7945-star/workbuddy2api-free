package main

import (
	"testing"

	"workbuddy2api/internal/auth"
)

// TestCountProxyAccounts 启动日志概览计数：只数真正启用代理（UseProxy）的账号，
// 直连账号与「有地址但显式关闭」的账号都不计入。
func TestCountProxyAccounts(t *testing.T) {
	auths := []*auth.Auth{
		{UID: "p1", ProxyURL: "http://h:1", ProxyEnabled: true},
		{UID: "p2", ProxyURL: "socks5://h:2", ProxyEnabled: true},
		{UID: "direct"},
		{UID: "off", ProxyURL: "http://h:3", ProxyEnabled: false},
	}
	if got := countProxyAccounts(auths); got != 2 {
		t.Errorf("countProxyAccounts=%d want 2", got)
	}
	if got := countProxyAccounts(nil); got != 0 {
		t.Errorf("countProxyAccounts(nil)=%d want 0", got)
	}
}
