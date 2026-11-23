package wskit

import (
	"encoding/json"
	"net/http"
	"reflect"
	"time"
)

// Hooks WebSocket 事件回调，任何字段都可以为 nil（表示不关心该事件）
type Hooks struct {
	// OnConnAuthn 连接前认证事件
	// 返回错误时会以 401 拒绝握手
	OnConnAuthn func(*http.Request) (userID string, err error)

	// OnConnect 在连接建立后回调
	OnConnect func(*Conn)

	// OnClose 在连接关闭后回调
	OnClose func(*Conn)

	// OnMessage 在收到文本原始帧时回调
	OnMessage func(*Conn, []byte)

	// OnBinaryMessage 在收到二进制帧时回调
	OnBinaryMessage func(*Conn, []byte)

	// OnUnrouted 在消息包含 route 字段但路由未命中时回调
	//
	// 若为 nil，未命中路由的消息会被静默丢弃（仅记录 Debug 日志）
	OnUnrouted func(*Conn, string, json.RawMessage)

	// OnError 在读写过程中发生错误时回调
	OnError func(*Conn, error)
}

// Option 用于配置 [Hub]
type Option func(*Hub)

// WithHooks 注入事件回调集合；为 nil 的字段不会被覆盖，因此可多次调用来组合。
func WithHooks(hks Hooks) Option {
	return func(h *Hub) {
		if hks.OnConnAuthn != nil {
			h.hooks.OnConnAuthn = hks.OnConnAuthn
		}
		if hks.OnConnect != nil {
			h.hooks.OnConnect = hks.OnConnect
		}
		if hks.OnClose != nil {
			h.hooks.OnClose = hks.OnClose
		}
		if hks.OnMessage != nil {
			h.hooks.OnMessage = hks.OnMessage
		}
		if hks.OnUnrouted != nil {
			h.hooks.OnUnrouted = hks.OnUnrouted
		}
		if hks.OnError != nil {
			h.hooks.OnError = hks.OnError
		}
	}
}

// WithLogger 注入日志器
func WithLogger(l Logger) Option {
	return func(h *Hub) {
		if l == nil {
			return
		}
		if v := reflect.ValueOf(l); v.Kind() == reflect.Ptr && v.IsNil() {
			return
		}
		h.log = l
	}
}

// WithReadBufferSize 设置默认 Upgrader 的读缓冲区大小
func WithReadBufferSize(n int) Option {
	return func(h *Hub) {
		if n > 0 {
			h.cfg.readBufferSize = n
		}
	}
}

// WithWriteBufferSize 设置默认 Upgrader 的写缓冲区大小
func WithWriteBufferSize(n int) Option {
	return func(h *Hub) {
		if n > 0 {
			h.cfg.writeBufferSize = n
		}
	}
}

// WithReadLimit 设置单条消息的最大字节数，默认 512 KiB
func WithReadLimit(n int64) Option {
	return func(h *Hub) {
		if n > 0 {
			h.cfg.readLimit = n
		}
	}
}

// WithReadDeadline 设置读超时，默认 60s
//
// 连接在此时间内未收到任何帧（PONG 或 PING）即被关闭，用于检测网络断开
//
// 注意：readDeadline 严格由心跳驱动续期，业务消息正常返回不续期；
// 也就是说客户端必须响应心跳（无论是服务端发 PING 后回 PONG，还是主动发 PING 让服务端回 PONG），否则即使一直在发业务消息也会超时
func WithReadDeadline(d time.Duration) Option {
	return func(h *Hub) {
		if d > 0 {
			h.cfg.readDeadline = d
		}
	}
}

// WithPingPeriod 设置服务端主动发送 PING 的周期，默认 30s
//
// 必须 < readDeadline PING 周期大于等于读超时会导致
// 连接在收到下一次 PONG 之前就被判定为断开。若配置值不满足该关系，New 会自动收敛为 readDeadline/2，保持一次重传余量
//
// 字段语义：pingPeriod > 0 启用服务端心跳；pingPeriod <= 0 禁用服务端心跳，
// 此时依赖客户端心跳——由客户端主动发送 PING 续期 readDeadline，本端 PingHandler 收到后回 PONG 并续期
func WithPingPeriod(d time.Duration) Option {
	return func(h *Hub) {
		switch {
		case d < 0:
			h.cfg.pingPeriod = 0 // 禁用
		case d > 0:
			h.cfg.pingPeriod = d
		}
	}
}

// WithWriteDeadline 设置单次写操作的超时时间，默认 10s
func WithWriteDeadline(d time.Duration) Option {
	return func(h *Hub) {
		if d > 0 {
			h.cfg.writeDeadline = d
		}
	}
}

// WithSendQueueSize 设置每条连接的发送队列长度，默认 256
//
// 队列满时发送方法返回 [ErrSendQueueFull]，不会阻塞调用方
func WithSendQueueSize(n int) Option {
	return func(h *Hub) {
		if n > 0 {
			h.cfg.sendQueueSize = n
		}
	}
}

// WithTabID 设置标签页 ID 解析函数，仅对已开启多 tab 的端类型生效
//
// 未设置时默认先读 query 参数 "tab"，再读请求头 "X-Tab-ID"
// 返回空字符串表示该连接不区分标签页，回落为同端单连
func WithTabID(fn func(*http.Request) string) Option {
	return func(h *Hub) {
		if fn != nil {
			h.tabID = fn
		}
	}
}

// WithClientType 设置客户端类型 ClientType  解析函数
//
// 未设置时默认先读 query 参数 "ct"，再读请求头 "ClientType"
func WithClientType(fn func(*http.Request) string) Option {
	return func(h *Hub) {
		if fn != nil {
			h.clientType = fn
		}
	}
}

// WithNodeID 设置集群节点 ID
//
// 集群模式下必须提供唯一的节点 ID，用于区分不同服务器，未设置时使用自动生成的随机 ID
func WithNodeID(id string) Option {
	return func(h *Hub) {
		if id != "" {
			h.nodeID = id
		}
	}
}

// WithRegistry 注入连接注册表
//
// 单机模式下无需调用
//
// 集群模式下注入基于 Redis / PostgreSQL 等的实现，用于跨进程共享连接位置信息
func WithRegistry(r IConnRegistry) Option {
	return func(h *Hub) {
		if r != nil {
			h.registry = r
		}
	}
}

// WithForwarder 注入消息转发器
//
// 单机模式下无需调用
//
// 集群模式下注入基于 Redis Pub/Sub / NATS 等的实现，用于跨节点转发消息
func WithForwarder(f IForwarder) Option {
	return func(h *Hub) {
		if f != nil {
			h.forwarder = f
		}
	}
}

// defaultTabID 默认的标签页 tabID 解析方法
func defaultTabID(r *http.Request) string {
	if v := r.URL.Query().Get("tab"); v != "" {
		return v
	}
	return r.Header.Get("X-Tab-ID")
}

// defaultClientType 默认的客户端类型 ClientType 解析方法
func defaultClientType(r *http.Request) string {
	if v := r.URL.Query().Get("ct"); v != "" {
		return v
	}
	return r.Header.Get("ClientType")
}
