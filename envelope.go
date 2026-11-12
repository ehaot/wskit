package wskit

import "encoding/json"

// envelope 路由格式的顶层信封
type envelope struct {
	Route string          // 路由
	Data  json.RawMessage // 数据
}

// decodeEnvelope 对一帧文本消息做单次分类，支持两种消息格式自动识别
//   - 路由格式：{"route":"/api/...","data":...}
//   - 原始格式："aaa" / 123 / {"a":"b"} 等
//
// 返回值：
//   - route:  路由路径（仅当 routed 为 true 时有意义）
//   - data:   业务 payload 的原始字节，延迟到 [Context.Bind] 时才解析
//   - routed: 是否为路由格式（即 JSON 对象且含非空 route 字段）
func decodeEnvelope(raw []byte) (route string, data json.RawMessage, routed bool) {
	i := firstNonSpace(raw)
	if i < 0 || raw[i] != '{' {
		return "", raw, false
	}
	var env envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", raw, false
	}
	if env.Route == "" {
		return "", raw, false
	}
	return env.Route, env.Data, true
}

// firstNonSpace 返回第一个非空白字符的索引，全为空白时返回 -1
func firstNonSpace(b []byte) int {
	for i, c := range b {
		if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
			return i
		}
	}
	return -1
}
