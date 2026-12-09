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

// closeMode 关闭模式
type closeMode uint8

const (
	// 读侧已失败（客户端主动断开、读超时、协议错误、超出读上限等），对端已不可用，不再写关闭帧，直接丢弃 out 并拆除连接
	closeNatural closeMode = iota
	// 业务主动关闭（Conn.Close/CloseWithCode、Hub.Remove、Hub.Close 停机），先等待排空 jobs，再排空 out 后写关闭帧
	closeGraceful
	// 连接被顶替或踢除（本地同槽位顶替、集群 kick），只排空 out，不等待排空 jobs，随后写关闭帧
	closeFlush
	// 保护性立即断开（慢消费者、集群续期未命中驱逐僵尸连接），直接写关闭帧并丢弃 out 中积压消息，不等待排空 jobs
	closeForced
)

// closeInfo 一次关闭的元信息
type closeInfo struct {
	mode    closeMode // 关闭模式
	payload []byte    // 关闭帧 payload，nil 表示不写帧
}

// Conn 表示一条已建立的 WebSocket 连接
type Conn struct {
	connID     string
	userID     string
	clientType string
	tabID      string
	slot       string // 同一用户下的唯一槽位键

	ws  *websocket.Conn
	hub *Hub

	out         chan Message   // 待写出的消息队列，容量取自 [Config.SendQueueSize]
	jobs        chan job       // 待处理的客户端消息队列，容量取自 [Config.HandlerQueueSize]
	workers     sync.WaitGroup // 消费 jobs 队列的工作组，容量取自 [Config.HandlerConcurrency]
	queuedBytes atomic.Int64   // 记录 jobs 中尚未处理的消息累计字节数，用于按字节上限判定慢消费者，上限为 [Config.HandlerQueueBytes]

	closeState atomic.Pointer[closeInfo] // 关闭状态，nil 表示未关闭
	sendClosed atomic.Bool               // 表示出站已关闭，Send 返回 ErrConnClosed
	writeStop  chan struct{}             // 用于通知 writePump 立即退出
	writeDone  chan struct{}             // writePump 退出后关闭，表示写侧已结束

	renewMiss int      // 连续续期未命中次数
	keys      sync.Map // 连接级自定义数据
}

func newConn(h *Hub, ws *websocket.Conn, r *http.Request, userID, clientType string) *Conn {
	c := &Conn{
		connID:     rand.Text(),
		userID:     userID,
		clientType: clientType,
		hub:        h,
		ws:         ws,
		out:        make(chan Message, h.cfg.SendQueueSize),
		jobs:       make(chan job, h.cfg.HandlerQueueSize),
		writeStop:  make(chan struct{}),
		writeDone:  make(chan struct{}),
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

// IsClosing 返回连接是否已进入关闭流程
func (c *Conn) IsClosing() bool { return c.closeState.Load() != nil }

// IsSendClosed 返回发送侧是否已关闭（Send 是否已不再接受消息）
//
// 优雅关闭排空 jobs 期间仍允许向客户端发送消息，此时返回 false；排空完成后才返回 true
func (c *Conn) IsSendClosed() bool { return c.sendClosed.Load() }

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
	if m.Type != websocket.TextMessage && m.Type != websocket.BinaryMessage {
		return ErrInvalidMessageType
	}
	if c.sendClosed.Load() {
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

// Close 以正常关闭码发起优雅关闭
//
// 该方法只发起关闭流程，不等待关闭完成；连接彻底关闭以 OnClose 回调为准
func (c *Conn) Close() { c.CloseWithCode(websocket.CloseNormalClosure, "") }

// CloseWithCode 以指定关闭码和说明发起优雅关闭
//
// 该方法只发起关闭流程，不等待关闭完成;连接彻底关闭以 OnClose 回调为准
func (c *Conn) CloseWithCode(code int, text string) {
	c.beginClose(closeGraceful, code, text)
}

// beginClose 抢占关闭权并进入指定关闭模式
//
// 返回 false 表示已有其它路径发起关闭，本次未抢占到关闭权
func (c *Conn) beginClose(mode closeMode, code int, text string) bool {
	if c.closeState.Load() != nil {
		return false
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
	info := &closeInfo{
		mode:    mode,
		payload: websocket.FormatCloseMessage(code, text),
	}
	if !c.closeState.CompareAndSwap(nil, info) {
		return false
	}
	c.wakeRead()
	return true
}

// 让阻塞中的 ReadMessage 立即返回
func (c *Conn) wakeRead() { _ = c.ws.SetReadDeadline(time.Now()) }

// 刷新读超时；关闭流程开始后改为立即到期，确保读侧尽快退出
func (c *Conn) refreshReadDeadline() error {
	// 先按正常超时续期，再检查关闭状态
	// 若 beginClose 的唤醒恰好落在检查与设值之间，会被本次续期覆盖，故设值后需再检查并补一次立即到期
	err := c.ws.SetReadDeadline(time.Now().Add(c.hub.cfg.ReadDeadline))
	if c.IsClosing() {
		return c.ws.SetReadDeadline(time.Now())
	}
	return err
}

// 循环向连接(客户端)写出消息
func (c *Conn) writePump() {
	ticker := time.NewTicker(c.hub.cfg.PingPeriod)
	defer ticker.Stop()
	defer close(c.writeDone)

	for {
		select {
		case m := <-c.out: // 写消息的 channel
			_ = c.ws.SetWriteDeadline(time.Now().Add(c.hub.cfg.WriteDeadline))
			if err := c.ws.WriteMessage(m.Type, m.Data); err != nil {
				if !c.IsClosing() {
					c.hub.reportError(c, err)
				}
				c.wakeRead()
				return
			}
			if m.Type == websocket.CloseMessage {
				return
			}
		case <-ticker.C:
			// 已进入关闭流程时不再续期与探活
			if c.IsClosing() {
				continue
			}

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

					if !c.beginClose(closeForced, CloseCodeRouteMismatch, "replaced by a newer connection") {
						continue // 已有其它路径发起关闭，写侧继续为其服务
					}
					return
				}
			}

			// 服务端心跳：续期未驱逐时才探活，避免客户端回 PONG 时撞上刚被关闭的 TCP 连接
			if err := c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(c.hub.cfg.WriteDeadline)); err != nil {
				if !c.IsClosing() {
					c.hub.reportError(c, err)
				}
				c.wakeRead()
				return
			}
		case <-c.writeStop: // 通知写侧立即退出
			return
		}
	}
}

// 循环读取(监听)消息
func (c *Conn) readPump() {
	defer c.hub.remove(c)

	c.ws.SetReadLimit(c.hub.cfg.ReadLimit)
	_ = c.refreshReadDeadline()

	// 服务端发 PING 客户端回 PONG
	// PONG 消息的处理方法
	c.ws.SetPongHandler(func(string) error {
		return c.refreshReadDeadline()
	})

	// 客户端发 PING 服务端回 PONG
	// PING 消息的处理方法
	c.ws.SetPingHandler(func(appData string) error {
		err := c.ws.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(c.hub.cfg.WriteDeadline))
		if err == nil {
			err = c.refreshReadDeadline()
		}
		return err
	})

	for {
		if c.IsClosing() {
			return
		}
		msgType, data, err := c.ws.ReadMessage()
		if err != nil {
			if !c.IsClosing() && websocket.IsUnexpectedCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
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
	// 只有抢到关闭权才记录日志，避免关闭流程中队列满产生重复告警
	if !c.beginClose(closeForced, CloseCodeSlowConsumer, "handler queue overflow") {
		return
	}
	c.hub.logger().Warn("wskit: handler queue overflow, close slow connection",
		"connID", c.connID, "userID", c.userID, "clientType", c.clientType,
		"reason", reason, "messageSize", size, "queueSize", c.hub.cfg.HandlerQueueSize, "queueBytes", c.hub.cfg.HandlerQueueBytes)
}

// 消费 job 队列中的消息
func (c *Conn) runWorker() {
	defer c.workers.Done()

	limit := c.hub.cfg.HandlerQueueBytes
	for j := range c.jobs {
		if limit > 0 { // 出队即释放该消息占用的字节额度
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
