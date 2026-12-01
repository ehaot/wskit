package wskit

import (
	"bytes"
	"encoding/json"
)

var routeLetters = []byte("route")

// envelope 路由格式的顶层信封
type envelope struct {
	Route string          // 路由
	Data  json.RawMessage // 数据
}

// 解码文本帧消息，识别消息格式
//   - 路由格式：{"route":"/api/...","data":...}
//   - 原始格式："aaa" / 123 / {"a":"b"} 等
//
// 返回值：
//   - route:  路由路径
//   - data:   业务 payload 的原始字节
//   - routed: 是否为路由格式
func decodeEnvelope(raw []byte) (route string, data json.RawMessage, routed bool) {
	if !hasRoute(raw) {
		return "", raw, false
	}

	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil || env.Route == "" {
		return "", raw, false
	}
	return env.Route, env.Data, true
}

// 判断文本帧，是否是路由格式
func hasRoute(b []byte) bool {
	i := 0
	// 跳过前导空白
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	// 必须以 '{' 开头
	if i >= len(b) || b[i] != '{' {
		return false
	}

	i++ // 跳过 '{'，从其后开始查找引号
	for {
		j := bytes.IndexByte(b[i:], '"')
		if j < 0 {
			return false
		}
		p := i + j
		// 判断文件帧内容是否包含 "route"
		if p+6 < len(b) && b[p+6] == '"' && bytes.EqualFold(b[p+1:p+6], routeLetters) {
			return true
		}
		i = p + 1
	}
}
