package wskit

import (
	"bytes"
	"encoding/json"
)

// rawMessage 是 json.RawMessage 的零拷贝版本
type rawMessage []byte

func (r *rawMessage) UnmarshalJSON(b []byte) error {
	*r = b
	return nil
}

// envelope 路由格式的顶层信封
type envelope struct {
	Route string     // 路由
	Data  rawMessage // 数据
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
	return env.Route, json.RawMessage(env.Data), true
}

// 判断文本帧，是否是路由格式
//
// 判定规则：
//   - 跳过前导空白后，必须以 '{' 开头
//   - 找到第一个 key 为 route 的位置(大小写不敏感)
//   - 该 key 的值必须是以双引号包裹的非空字符串
//   - 命中第一个 route key 后立即给出结论，不再向后扫描
func hasRoute(b []byte) bool {
	if len(b) < 11 {
		return false
	}
	i := 0
	// 跳过前导空白
	for i < len(b) && isJSONSpace(b[i]) {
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
		// 判断引号内是否是 route
		if p+6 < len(b) && b[p+6] == '"' && equalRouteKey(b, p) {
			r := p + 7
			// 跳过 key 与冒号之间的空白
			for r < len(b) && isJSONSpace(b[r]) {
				r++
			}
			// 不是 key 位置，继续向后查找
			if r >= len(b) || b[r] != ':' {
				i = p + 1
				continue
			}
			// 找到第一个 route key，只依据它的值判定
			r++
			for r < len(b) && isJSONSpace(b[r]) {
				r++
			}
			// 值必须是以双引号包裹的非空字符串
			return r+1 < len(b) && b[r] == '"' && b[r+1] != '"'
		}
		i = p + 1
	}
}

// 判断引号内的 5 个字节是否为 route
func equalRouteKey(b []byte, p int) bool {
	return (b[p+1]|0x20) == 'r' && (b[p+2]|0x20) == 'o' && (b[p+3]|0x20) == 'u' && (b[p+4]|0x20) == 't' && (b[p+5]|0x20) == 'e'
}

// 判断是否为 JSON 空白字符
func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}
