package wskit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// Config 配置项
//
// 取值约定：
//   - n > 0   使用该值
//   - n == 0  使用默认值(零值即「未设置」)
//   - n == -1 禁用该特性，仅 [HandlerQueueBytes] 支持；其余字段负值同样回退默认值
type Config struct {
	ReadLimit          int64         // 单条消息字节上限，默认 512 KiB，超限则关闭连接
	PingPeriod         time.Duration // 服务端主动发送 PING 的周期，默认 30s，必须小于 ReadDeadline
	ReadDeadline       time.Duration // 单次读超时/网络断开检测，默认 60s，此时间内未收到任何帧则关闭连接
	WriteDeadline      time.Duration // 单次写操作的超时时间，默认 10s
	CloseTimeout       time.Duration // 优雅关闭时等待 jobs 队列排空的最长时间，默认 10s，超时后降级为强制关闭
	SendQueueSize      int           // 单连接的发送队列最大长度，默认 256，按需增长至该上限
	HandlerQueueSize   int           // 单连接的待处理消息队列最大长度，默认 256，按需增长至该上限
	HandlerQueueBytes  int64         // 单连接待处理消息的累计字节上限，默认 4 MiB，-1 表示禁用字节上限(只按条数限制)
	HandlerConcurrency int           // 单连接最大并发消费队列的 worker 数量，默认 2，最大 64
	WorkerCount        int           // 全局 worker 池协程数量，默认 1024

	// 集群模式下连续多少次「续期未命中」后驱逐连接，默认 4
	//
	// 连接每次心跳续期时，若注册表中已不再属于本连接（被新连接顶替，或条目已过期），计为一次未命中；连续未命中达到该次数后主动关闭连接
	RenewMismatchEvictAfter int
}

// setting 是 Config 解析后的内部形态
type setting struct {
	Config

	// 允许多标签页多连接的客户端集合
	multiTabTypes map[string]struct{}
}

// 判断某客户端是否开启多标签页多连接
func (c *setting) enabledMultiTab(clientType string) bool {
	if clientType == "" || c.multiTabTypes == nil {
		return false
	}
	_, ok := c.multiTabTypes[clientType]
	return ok
}

// 把对外 [Config] 解析为内部 setting
func (c Config) resolve() setting {
	s := defaultSetting()

	if c.ReadLimit > 0 {
		s.ReadLimit = c.ReadLimit
	}
	if c.ReadDeadline > 0 {
		s.ReadDeadline = c.ReadDeadline
	}
	if c.PingPeriod >= time.Second {
		s.PingPeriod = c.PingPeriod
	}
	if c.WriteDeadline > 0 {
		s.WriteDeadline = c.WriteDeadline
	}
	if c.CloseTimeout > 0 {
		s.CloseTimeout = c.CloseTimeout
	}
	if c.SendQueueSize > 0 {
		s.SendQueueSize = c.SendQueueSize
	}
	if c.HandlerQueueSize > 0 {
		s.HandlerQueueSize = c.HandlerQueueSize
	}
	if c.HandlerConcurrency > 0 {
		s.HandlerConcurrency = min(c.HandlerConcurrency, 64)
	}
	if c.RenewMismatchEvictAfter > 0 {
		s.RenewMismatchEvictAfter = c.RenewMismatchEvictAfter
	}
	if c.WorkerCount > 0 {
		s.WorkerCount = max(c.WorkerCount, 2*s.HandlerConcurrency, 64)
	}

	switch {
	case c.HandlerQueueBytes == -1:
		s.HandlerQueueBytes = 0
	case c.HandlerQueueBytes > 0:
		// 字节上限不得小于单条消息上限，否则一条合法的大消息就会被直接判定为慢消费者
		s.HandlerQueueBytes = max(c.HandlerQueueBytes, s.ReadLimit)
	}

	return s
}

// 返回默认配置
func defaultSetting() setting {
	return setting{
		Config: Config{
			ReadLimit:               512 * 1024,
			ReadDeadline:            60 * time.Second,
			PingPeriod:              30 * time.Second,
			WriteDeadline:           10 * time.Second,
			CloseTimeout:            10 * time.Second,
			SendQueueSize:           256,
			HandlerQueueSize:        256,     // 条数上限挡住「大量小消息」
			HandlerQueueBytes:       4 << 20, // 字节上限挡住「少量大消息」，避免大帧在队列里堆积撑爆内存
			HandlerConcurrency:      2,
			WorkerCount:             1024,
			RenewMismatchEvictAfter: 4,
		},
	}
}

// Hooks WebSocket 事件回调，任何字段都可以为 nil
type Hooks struct {
	// OnConnAuthn 连接前认证事件，返回错误时会以 401 拒绝握手
	OnConnAuthn func(*http.Request) (userID string, err error)

	// OnConnect 在连接建立后、开始读取消息前回调
	//
	// 业务后续需要请求中的信息时(如 Header、Cookie、URL 参数)，可在此处取出所需的值并通过 Conn.Set 保存
	//
	// 该回调在 Hub.Upgrade 中同步执行，请勿做耗时操作
	OnConnect func(*Conn, *http.Request)

	// OnClose 在连接关闭后回调
	OnClose func(*Conn)

	// OnMessage 在收到文本原始帧时回调
	//
	// 「原始帧」指不含 route 字段的文本消息，带 route 的消息走路由表
	OnMessage func(*Conn, []byte)

	// OnBinaryMessage 在收到二进制帧时回调
	OnBinaryMessage func(*Conn, []byte)

	// OnUnrouted 在消息包含 route 字段但路由未命中时回调
	//
	// 若为 nil，未命中路由的消息会被直接静默丢弃
	OnUnrouted func(*Conn, string, json.RawMessage)

	// OnError 在发生错误时回调，c 可能为 nil
	//
	// 触发场景：读写错误、panic、集群异常、慢消费者错误
	//
	// 未设置时框架在库内以 Error 级别打印这些错误；设置后只回调业务侧，不再重复打印
	OnError func(*Conn, error)

	// OnSendAborted 在消息写出失败、连接拆除时回调
	//
	// 把未写出的消息交给业务侧处理，避免消息丢失，回调在连接拆除流程中同步执行，必须快速返回
	//
	// 回调参数：
	//   - *Message: 触发写失败的消息，非写错误时为 nil
	//   - []Message: 发送队列中从未被写协程取走的消息
	//   - error: 触发失败的写错误，非写错误关闭时为 nil
	OnSendAborted func(*Conn, *Message, []Message, error)
}

// SetHooks 注入事件回调集合，为 nil 的字段不会被覆盖
func (h *Hub) SetHooks(hks Hooks) {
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
	if hks.OnBinaryMessage != nil {
		h.hooks.OnBinaryMessage = hks.OnBinaryMessage
	}
	if hks.OnUnrouted != nil {
		h.hooks.OnUnrouted = hks.OnUnrouted
	}
	if hks.OnError != nil {
		h.hooks.OnError = hks.OnError
	}
	if hks.OnSendAborted != nil {
		h.hooks.OnSendAborted = hks.OnSendAborted
	}
}

// SetClientType 设置客户端类型解析函数
//
// 返回空字符串表示该连接不参与客户端类型区分
func (h *Hub) SetClientType(fn func(*http.Request) string) {
	if fn != nil {
		h.clientType = fn
	}
}

// SetTabID 设置标签页 ID 解析函数，仅对已开启多 tab 的客户端类型生效
//
// 未设置时默认先读 query 参数 "tab"，再读请求头 "X-Tab-ID"
//
// 返回空字符串表示该连接不区分标签页，回落为同端单连
func (h *Hub) SetTabID(fn func(*http.Request) string) {
	if fn != nil {
		h.tabID = fn
	}
}

// SetMultiTab 设置某客户端启用多标签页多连接
//
// clientTypes 指定允许并存的客户端类型，客户端类型由 [Hub.SetClientType] 解析；列出的值必须与 SetClientType 的返回值一致
//
// 启用后同一用户同一端可建立任意多条连接(客户端换一个 TabID 即可)，库不做连接数限制，防刷需由业务侧通过鉴权、单用户连接上限或限流自行处理
func (h *Hub) SetMultiTab(clientTypes ...string) {
	var m map[string]struct{}
	for _, t := range clientTypes {
		if t == "" {
			continue
		}
		if m == nil {
			m = make(map[string]struct{}, len(clientTypes))
		}
		m[t] = struct{}{}
	}
	h.cfg.multiTabTypes = m
}

// SetNodeID 设置集群节点 ID，必须在建立任何连接之前调用
//
// 集群模式下必须提供唯一的节点 ID，用于区分不同服务器，未设置时使用自动生成的随机 ID
func (h *Hub) SetNodeID(id string) error {
	if id == "" || id == h.nodeID {
		return nil
	}
	if n := h.pool.size(); n > 0 {
		return &opError{op: "set node id failed", err: fmt.Errorf("node id locked by %d live connections", n)}
	}
	if !h.hasForwarder() {
		h.nodeID = id
		return nil
	}
	old := h.nodeID
	ctx := context.Background()
	if err := h.forwarder.Subscribe(ctx, id, h.handleForwarded); err != nil {
		return &opError{op: "forwarder resubscribe failed, nodeID stays " + old, err: err}
	}
	if err := h.forwarder.Unsubscribe(ctx, old); err != nil {
		h.logger().Warn("wskit: forwarder unsubscribe failed, old channel may still deliver", "nodeID", old, "err", err)
	}
	h.nodeID = id
	return nil
}

// SetRegistry 注入连接注册表
//
// 单机模式下无需调用；集群模式下注入基于 Redis / PostgreSQL 等的实现，用于跨进程共享连接位置信息
func (h *Hub) SetRegistry(r IConnRegistry) {
	if r != nil {
		h.registry = r
	}
}

// SetForwarder 注入消息转发器，并立即订阅本节点的转发消息
//
// 单机模式下无需调用；集群模式下注入基于 Redis Pub/Sub / NATS 等的实现，用于跨节点转发消息
//
// 建议先调用 [Hub.SetNodeID] 再调用本方法：订阅会直接使用最终 nodeID；反之 SetNodeID 需额外迁移订阅(先订阅新频道、再退订旧频道)
func (h *Hub) SetForwarder(f IForwarder) error {
	if f == nil {
		return nil
	}
	if err := f.Subscribe(context.Background(), h.nodeID, h.handleForwarded); err != nil {
		return &opError{op: "forwarder subscribe failed", err: err}
	}
	h.forwarder = f
	return nil
}

// 默认的标签页 tabID 解析方法
func defaultTabID(r *http.Request) string {
	if v := r.URL.Query().Get("tab"); v != "" {
		return v
	}
	return r.Header.Get("X-Tab-ID")
}

// 默认的客户端类型解析方法
//
// 默认不区分客户端类型：所有连接归为同一端，同一用户只保留一条连接
//
// 需要多端并存（如 web 与 app 同时在线）时由业务系统传入解析函数
func defaultClientType(r *http.Request) string { return "" }
