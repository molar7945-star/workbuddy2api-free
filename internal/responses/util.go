// util.go 放 responses 包内共用的小工具（JSON 便利函数、id 生成）。
package responses

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

// quoteJSON 把字符串编码为 JSON 字符串字面量（用于填充 json.RawMessage 字段）。
func quoteJSON(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		// json.Marshal 对 string 不会失败；兜底返回空 JSON 字符串而不是 panic。
		return `""`
	}
	return string(b)
}

// randomSuffix 生成短随机 id 后缀（8 字节 hex）。
// 用 crypto/rand 而非时间戳：同一毫秒内多次压缩也不能撞 id（客户端按 id 去重/引用）。
func randomSuffix() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// 熵源异常时退化为时间戳，保证仍能产出唯一性尚可的 id（不 panic）。
		return hex.EncodeToString([]byte(time.Now().Format("150405.000000")))
	}
	return hex.EncodeToString(b[:])
}

// nowUnix 当前 Unix 秒。
func nowUnix() int64 { return time.Now().Unix() }
