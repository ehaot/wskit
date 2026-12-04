package wskit

import (
	"context"
	"crypto/rand"
	"net/http"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

const multiTabSeparator = "\x1f"

// 所有连接共享的心跳响应内容，只读，禁止修改
var pongPayload = []byte("PONG")

// job 投递给每连接 worker 的消息
type job struct {
	msgType int
	data    []byte
}

// Conn 表示一条已建立的 WebSocket 连接
type Conn struct {
	connID     string
	userID     string
	clientType string
	tabID      string
	slot       string // 同一用户下的唯一槽位键

	Request *http.Request // 升级前的 HTTP 请求
	ws      *websocket.Conn
	hub     *Hub

	out         chan Message   // 待写出的消息队列，容量取自 [Config.SendQueueSize]
	jobs        chan job       // 待处理的客户端消息队列，容量取自 [Config.HandlerQueueSize]
	workers     sync.WaitGroup // 消费 jobs 队列的工作组，容量取自 [Config.HandlerConcurrency]
	queuedBytes atomic.Int64   // 记录 jobs 中尚未处理的消息累计字节数，用于按字节上限判定慢消费者，上限为 [Config.HandlerQueueBytes]

	done   chan struct{} // 表示 物理拆除已开始，此时关闭帧已经写出
	closed atomic.Bool   // 表示 已进入关闭流程、不再接受新的发送

	renewMiss int // 连续续期未命中次数

	keys sync.Map // 连接级自定义数据
}

func newConn(h *Hub, ws *websocket.Conn, r *http.Request, userID, clientType string) *Conn {
	c := &Conn{
		connID:     rand.Text(),
		userID:     userID,
		clientType: clientType,
		Request:    r,
		hub:        h,
		ws:         ws,
		out:        make(chan Message, h.cfg.SendQueueSize),
		jobs:       make(chan job, h.cfg.HandlerQueueSize),
		done:       make(chan struct{}),
	}

	// 计算连接槽位
	c.slot = c.clientType
	if h.cfg.enabledMultiTab(c.clientType) {
		if c.tabID = h.tabID(r); c.tabID != "" {
			c.slot = c.clientType + multiTabSeparator + c.tabID
		}
	}

	return c
}

// ConnID 返回连接的唯一标识
func (c *Conn) ConnID() string { return c.connID }

// UserID 返回连接所属用户，匿名连接为空
func (c *Conn) UserID() string { return c.userID }

// ClientType 返回客户端类型
func (c *Conn) ClientType() string { return c.clientType }

// TabID 返回浏览器标签页标识
func (c *Conn) TabID() string { return c.tabID }

// IsClosed 返回连接是否已关闭
func (c *Conn) IsClosed() bool { return c.closed.Load() }

// RemoteAddr 返回客户端地址
func (c *Conn) RemoteAddr() string { return c.ws.RemoteAddr().String() }

// Set 存储连接级自定义数据，传入 nil 表示删除
func (c *Conn) Set(key string, val any) {
	if val == nil {
		c.keys.Delete(key)
		return
	}
	c.keys.Store(key, val)
}

// Get 读取连接级自定义数据
func (c *Conn) Get(key string) (any, bool) {
	return c.keys.Load(key)
}

// Del 删除连接级自定义数据
func (c *Conn) Del(key string) {
	c.keys.Delete(key)
}

// Send 把消息放入发送队列
//
// 队列满时立即返回 [ErrSendQueueFull]，不阻塞调用方
func (c *Conn) Send(m Message) error {
	if c.closed.Load() {
		return ErrConnClosed
	}
	select {
	case c.out <- m:
		return nil
	default:
		return ErrSendQueueFull
	}
}

// SendText 发送文本消息
func (c *Conn) SendText(s string) error { return c.Send(Text(s)) }

// SendTextRaw 以文本帧发送字节切片
func (c *Conn) SendTextRaw(b []byte) error { return c.Send(TextRaw(b)) }

// SendBinary 发送二进制消息
func (c *Conn) SendBinary(b []byte) error { return c.Send(Binary(b)) }

// SendJSON 将 v 序列化为 JSON 后发送
func (c *Conn) SendJSON(v any) error {
	m, err := JSON(v)
	if err != nil {
		return err
	}
	return c.Send(m)
}

// Close 以正常关闭码关闭连接
func (c *Conn) Close() error { return c.CloseWithCode(websocket.CloseNormalClosure, "") }

// CloseWithCode 以指定关闭码和说明关闭连接
func (c *Conn) CloseWithCode(code int, text string) error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}

	// 关闭帧 payload 上限 125 字节，超长会导致控制帧写出失败，客户端收到 1006 而非预期关闭码
	const maxReason = 123
	if len(text) > maxReason {
		text = text[:maxReason]
		// 截断点可能落在多字节字符中间，向前回退到最近的合法边界
		for len(text) > 0 && !utf8.ValidString(text) {
			text = text[:len(text)-1]
		}
	}

	payload := websocket.FormatCloseMessage(code, text)
	select {
	case c.out <- Message{Type: websocket.CloseMessage, Data: payload}:
	default: // 队列满时直接关闭连接
		_ = c.ws.WriteControl(websocket.CloseMessage, payload, time.Now().Add(c.hub.cfg.WriteDeadline))
		_ = c.ws.Close()
	}
	return nil
}

// Meta 返回连接在集群中的位置信息快照
func (c *Conn) Meta() ConnMeta {
	return ConnMeta{
		ConnID:     c.connID,
		UserID:     c.userID,
		ClientType: c.clientType,
		TabID:      c.tabID,
		NodeID:     c.hub.nodeID,
	}
}

// 循环向连接(客户端)写出消息
func (c *Conn) writePump() {
	ticker := time.NewTicker(c.hub.cfg.PingPeriod)
	defer ticker.Stop()

	defer func() { _ = c.ws.Close() }()

	for {
		select {
		case m := <-c.out: // 写消息的 channel
			_ = c.ws.SetWriteDeadline(time.Now().Add(c.hub.cfg.WriteDeadline))
			if err := c.ws.WriteMessage(m.Type, m.Data); err != nil {
				c.hub.reportError(c, err)
				return
			}
			if m.Type == websocket.CloseMessage {
				return
			}
		case <-ticker.C:
			// 集群续期：同时校验注册记录是否存在、用户槽位是否仍归属本连接
			ok, err := c.hub.registry.Renew(context.Background(), c.Meta())
			switch {
			case err != nil: // 与注册表通信失败，本次无法判定，既不清零计数也不驱逐，避免瞬时抖动导致误踢
				c.hub.logger().Warn("wskit: registry renew failed, keep connection", "err", err, "connID", c.connID, "userID", c.userID)
			case ok: // 仍归本连接，清零连续未命中计数
				c.renewMiss = 0
			default:
				c.renewMiss++
				if n := c.hub.cfg.RenewMismatchEvictAfter; n > 0 && c.renewMiss >= n {
					c.hub.logger().Info("wskit: evict zombie connection after renew misses",
						"connID", c.connID, "userID", c.userID, "clientType", c.clientType, "misses", c.renewMiss)

					if !c.closed.CompareAndSwap(false, true) {
						return // 已由其它路径发起关闭时无需重复写帧，直接退出
					}
					// 已被顶替或条目过期，累计未命中，达到阈值后按僵尸连接关闭
					_ = c.ws.SetWriteDeadline(time.Now().Add(c.hub.cfg.WriteDeadline))
					_ = c.ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(CloseCodeRouteMismatch, "replaced by a newer connection"))
					return
				}
			}

			// 服务端心跳
			// 续期未驱逐时才探活，避免客户端回 PONG 时撞上刚被关闭的 TCP 连接
			if err := c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(c.hub.cfg.WriteDeadline)); err != nil {
				c.hub.reportError(c, err)
				return
			}
		case <-c.done: // 连接已关闭
			return
		}
	}
}

// 循环读取(监听)消息
func (c *Conn) readPump() {
	defer c.hub.remove(c)

	if fn := c.hub.hooks.OnConnect; fn != nil {
		c.hub.invoke(c, "OnConnect", fn)
	}

	c.ws.SetReadLimit(c.hub.cfg.ReadLimit)
	_ = c.ws.SetReadDeadline(time.Now().Add(c.hub.cfg.ReadDeadline))

	// 服务端发 PING 客户端回 PONG
	// PONG 消息的处理方法
	c.ws.SetPongHandler(func(string) error {
		return c.ws.SetReadDeadline(time.Now().Add(c.hub.cfg.ReadDeadline))
	})

	// 客户端发 PING 服务端回 PONG
	// PING 消息的处理方法
	c.ws.SetPingHandler(func(appData string) error {
		_ = c.ws.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(c.hub.cfg.WriteDeadline))
		return c.ws.SetReadDeadline(time.Now().Add(c.hub.cfg.ReadDeadline))
	})

	for {
		msgType, data, err := c.ws.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				c.hub.reportError(c, err)
			}
			return
		}

		// 客户端应用层心跳，客户端检测服务端是否存活
		if msgType == websocket.TextMessage && len(data) == 4 && string(data) == "PING" {
			_ = c.SendTextRaw(pongPayload)
			continue
		}

		if !c.enqueue(job{msgType: msgType, data: data}) {
			return
		}
	}
}

// 把消息加入 job 队列中
func (c *Conn) enqueue(j job) bool {
	size := int64(len(j.data))
	limit := c.hub.cfg.HandlerQueueBytes

	// 先按字节预留额度，再尝试入队，超限则回滚
	if limit > 0 && c.queuedBytes.Add(size) > limit {
		c.queuedBytes.Add(-size)
		c.dropSlow(size, "byte-limit")
		return false
	}

	select {
	case c.jobs <- j:
		return true
	default:
		c.queuedBytes.Add(-size)
		c.dropSlow(size, "queue-full")
		return false
	}
}

// 按慢消费者关闭连接
func (c *Conn) dropSlow(size int64, reason string) {
	c.hub.logger().Warn("wskit: handler queue overflow, close slow connection",
		"connID", c.connID, "userID", c.userID, "clientType", c.clientType,
		"reason", reason, "messageSize", size, "queueSize", c.hub.cfg.HandlerQueueSize, "queueBytes", c.hub.cfg.HandlerQueueBytes)

	_ = c.CloseWithCode(CloseCodeSlowConsumer, "handler queue overflow")
}

// 消费 job 队列中的消息
func (c *Conn) runWorker() {
	defer c.workers.Done()

	limit := c.hub.cfg.HandlerQueueBytes
	for j := range c.jobs {
		// 出队即释放该消息占用的字节额度
		if limit > 0 {
			c.queuedBytes.Add(-int64(len(j.data)))
		}
		c.dispatch(j)
	}
}

// 分发消息
func (c *Conn) dispatch(j job) {
	defer func() {
		if r := recover(); r != nil {
			c.hub.logger().Error("wskit: panic in handler",
				"connID", c.connID, "userID", c.userID, "clientType", c.clientType, "panic", r, "stack", string(debug.Stack()))
		}
	}()

	// 二进制帧，原样交给业务回调
	if j.msgType != websocket.TextMessage {
		if c.hub.hooks.OnBinaryMessage != nil {
			c.hub.hooks.OnBinaryMessage(c, j.data)
		}
		return
	}

	// 文本帧：先解码信封，判断是否路由格式
	route, data, routed := decodeEnvelope(j.data)
	if routed {
		if handler := c.hub.router.lookup(route); handler != nil {
			ctx := c.hub.getContext(c, route, data)
			defer c.hub.putContext(ctx)
			handler(ctx)
			return
		}
		// 路由未命中
		if c.hub.hooks.OnUnrouted != nil {
			c.hub.hooks.OnUnrouted(c, route, data)
		}
		return
	}

	// 原始格式
	if c.hub.hooks.OnMessage != nil {
		c.hub.hooks.OnMessage(c, j.data)
	}
}
