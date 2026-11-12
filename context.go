package wskit

import "encoding/json"

// WebSocket 消息处理上下文
type Context struct {
	*Conn

	route string
	data  json.RawMessage
}

// Route 返回当前消息匹配的路由路径
func (c *Context) Route() string { return c.route }

// Data 返回当前消息的原始数据字节
func (c *Context) Data() json.RawMessage { return c.data }

// Bind 将消息 data 反序列化到 v 中
func (c *Context) Bind(v any) error {
	if len(c.data) == 0 {
		return nil
	}
	return json.Unmarshal(c.data, v)
}
