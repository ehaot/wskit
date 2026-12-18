package wskit

import (
	"context"
	"crypto/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

const multiTabSeparator = "\x1f"

// 所有连接共享的心跳响应内容，只读，禁止修改
var pongPayload = []byte("PONG")

// job 表示投递给全局 worker 池处理的客户端消息
type job struct {
	msgType int
	data    []byte
}

// writeFailure 记录首个写失败的业务消息
type writeFailure struct {
	msg Message
	err error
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
	pending     sync.WaitGroup // 排队中 + 执行中的待处理消息计数，用于关闭排空
	queuedBytes atomic.Int64   // 记录 jobs 中尚未处理的消息累计字节数，用于按字节上限判定慢消费者，上限为 [Config.HandlerQueueBytes]
	active      atomic.Int32   // 已占用的全局 worker 数，上限为 [Config.HandlerConcurrency]

	closeState atomic.Pointer[closeInfo] // 关闭状态，nil 表示未关闭
	sendClosed atomic.Bool               // 表示是否仍允许向客户端发送消息
	writeStop  chan struct{}             // 用于通知 writePump 立即退出
	writeDone  chan struct{}             // writePump 退出后关闭，表示写侧已结束
	writeFail  *writeFailure             // 首个写失败的业务消息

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

// IsSendClosed 返回发送侧是否已关闭(是否停止向客户端发送消息)
//
// 优雅关闭排空 jobs 期间仍允许向客户端发送消息，此时返回 false；排空完成后才返回 true
//
// 写协程写失败时发送侧同样不可用，返回 true
func (c *Conn) IsSendClosed() bool { return c.sendClosed.Load() }

// RemoteAddr 返回客户端地址
func (c *Conn) RemoteAddr() string { return c.ws.RemoteAddr().String() }

// LocalAddr 返回本机服务端地址
func (c *Conn) LocalAddr() string { return c.ws.LocalAddr().String() }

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

// Meta 返回连接在集群中的信息快照
func (c *Conn) Meta() ConnMeta {
	return ConnMeta{
		ConnID:     c.connID,
		UserID:     c.userID,
		ClientType: c.clientType,
		TabID:      c.tabID,
		NodeID:     c.hub.nodeID,
	}
}

// 刷新读超时：关闭流程开始或写侧已失败后改为立即到期，确保读侧尽快退出
func (c *Conn) refreshReadDeadline() error {
	// 处理 beginClose 方法设置 closeState 时与 SetReadDeadline 的竞态
	// 先按正常超时续期，再检查关闭状态
	err := c.ws.SetReadDeadline(time.Now().Add(c.hub.cfg.ReadDeadline))
	if c.IsClosing() || c.IsSendClosed() {
		return c.ws.SetReadDeadline(time.Now())
	}
	return err
}

// 处理写侧失败：关闭发送侧、唤醒读侧并上报错误
func (c *Conn) failWrite(op string, err error) {
	report := !c.IsClosing()
	c.sendClosed.Store(true)
	// 让阻塞中的 ReadMessage 立即返回
	_ = c.ws.SetReadDeadline(time.Now())
	if report { // 避免写失败造成大量错误上报，所以只在未关闭时上报，关闭过程中的失败由 OnSendAborted 处理
		c.hub.reportError(c, err, op)
	}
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
				if m.isDataFrame() { // 只记录业务帧，关闭帧写失败不算业务消息
					c.writeFail = &writeFailure{msg: m, err: err}
					c.failWrite("write message failed", err)
				} else {
					c.failWrite("write close frame failed", err)
				}
				return
			}
			if m.Type == websocket.CloseMessage {
				return
			}
		case <-ticker.C: // 服务端心跳 channel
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
				c.failWrite("write ping failed", err)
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

	// PONG 消息的处理方法：服务端发 PING 客户端回 PONG
	c.ws.SetPongHandler(func(string) error {
		return c.refreshReadDeadline()
	})

	// PING 消息的处理方法：客户端发 PING 服务端回 PONG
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
			// 正常关闭(1000/1001)不算错误；连接已开始关闭或写侧已失败时，写侧已上报过，不再重复上报
			if !c.IsClosing() && !c.IsSendClosed() && !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				c.hub.reportError(c, err)
			}
			return
		}
		// 客户端应用层心跳：客户端检测服务端是否存活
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
		// 按慢消费者关闭连接并上报报错
		if c.beginClose(closeForced, CloseCodeSlowConsumer, "byte-limit") {
			c.hub.reportError(c, ErrSlowConsumer, "byte-limit close slow connection")
		}
		return false
	}

	c.pending.Add(1)
	select {
	case c.jobs <- j:
		// 尝试为连接申请全局消费槽位，并将连接推入 worker 池就绪队列
		if c.tryAcquireSlot() {
			// 占槽后复查，避免消息已被其他 worker 取走时仍推送空任务
			if len(c.jobs) > 0 {
				c.hub.workers.push(c)
			} else {
				c.active.Add(-1)
			}
		}
		return true
	default:
		c.pending.Done()
		if limit > 0 {
			c.queuedBytes.Add(-size)
		}
		if c.beginClose(closeForced, CloseCodeSlowConsumer, "queue-full") {
			c.hub.reportError(c, ErrSlowConsumer, "queue-full close slow connection")
		}
		return false
	}
}

// 尝试为连接申请全局消费槽位
func (c *Conn) tryAcquireSlot() bool {
	k := int32(c.hub.cfg.HandlerConcurrency)
	for {
		a := c.active.Load()
		if a >= k {
			return false
		}
		if c.active.CompareAndSwap(a, a+1) {
			return true
		}
		// CAS 失败，并不表示 worker 槽位已达上限，重新读取新值判断
	}
}

// 全局 worker 消费连接上的就绪任务
func (c *Conn) consumeJobs() {
	limit := c.hub.cfg.HandlerQueueBytes
	for {
		select {
		case j, ok := <-c.jobs:
			if !ok {
				c.active.Add(-1)
				return
			}
			if limit > 0 { // 出队即释放该消息占用的字节额度
				c.queuedBytes.Add(-int64(len(j.data)))
			}
			c.dispatch(j)
			c.pending.Done()
		default:
			// 先释放槽位再复查队列
			c.active.Add(-1)
			if len(c.jobs) > 0 && c.tryAcquireSlot() {
				continue // 有新消息，继续消费
			}
			return
		}
	}
}

// 分发消息
func (c *Conn) dispatch(j job) {
	defer c.hub.recoverHook(c, "handler")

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
