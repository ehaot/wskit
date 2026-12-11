package wskit

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// Hub 是工具库的核心类型，负责升级连接、管理连接池并分发消息
type Hub struct {
	nodeID string // 节点ID
	log    ILogger
	cfg    setting
	router router // 消息路由表——路由数据
	hooks  Hooks

	Upgrader *websocket.Upgrader

	pool    *pool     // 本机 websocket 连接池
	ctxPool sync.Pool // 路由上下文对象池

	tabID      func(*http.Request) string // tabID 解析浏览器标签页 ID，仅对开启多 tab 的客户端调用
	clientType func(*http.Request) string // clientType 解析客户端类型

	registry            IConnRegistry // 集群模式下连接的注册表
	forwarder           IForwarder    // 集群模式下消息的转发器
	forwarderSubscribed bool          // 是否已向集群消息转发器完成订阅

	closed bool // 表示 Hub 已关闭，不再接收新连接
	mu     sync.RWMutex
	wg     sync.WaitGroup
}

// New 按默认配置创建 Hub 实例
func New() *Hub { return NewWithConfig(Config{}) }

// NewWithConfig 按自定义配置创建 Hub 实例，未填写的字段使用默认值
func NewWithConfig(cfg Config) *Hub {
	s := resolve(cfg)

	// 心跳周期必须小于读超时，否则连接会被误判为断开
	if s.PingPeriod >= s.ReadDeadline {
		s.PingPeriod = s.ReadDeadline / 2
	}

	h := &Hub{
		cfg:        s,
		nodeID:     rand.Text(),
		pool:       newPool(),
		ctxPool:    sync.Pool{New: func() any { return new(Context) }},
		router:     newRouter(),
		forwarder:  noopForwarder{},
		clientType: defaultClientType,
		tabID:      defaultTabID,
		Upgrader: &websocket.Upgrader{
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
		},
	}

	h.registry = &localRegistry{hub: h}
	return h
}

// Upgrade 将 HTTP 请求升级为 WebSocket 连接
func (h *Hub) Upgrade(w http.ResponseWriter, r *http.Request) error {
	h.mu.RLock()
	if h.closed {
		h.mu.RUnlock()
		return ErrClosed
	}
	h.wg.Add(1)
	h.mu.RUnlock()

	started := false
	defer func() {
		if !started {
			// 升级失败或未真正建立连接时，释放计数，避免 Close 等待一个不会退出的连接
			h.wg.Done()
		}
	}()

	// 连接前的认证事件
	var userID string
	if h.hooks.OnConnAuthn != nil {
		uid, err := h.hooks.OnConnAuthn(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return err
		}
		userID = uid
	}

	clientType := h.clientType(r)

	wsConn, err := h.Upgrader.Upgrade(w, r, nil)
	if err != nil {
		return err // gorilla 内部已写出错误响应，所以直接返回
	}

	c := newConn(h, wsConn, r, userID, clientType)

	evicted := h.pool.add(c)

	// 入池后复查 Hub 是否已关闭：Hub.Close() 在 pool.rangeAll 后如果有新连接入池会导致该连接无法被关闭
	h.mu.RLock()
	closed := h.closed
	h.mu.RUnlock()
	if closed {
		h.pool.remove(c)
		// 读写协程尚未启动，直接写关闭帧后关闭底层连接
		_ = wsConn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, "server shutting down"),
			time.Now().Add(h.cfg.WriteDeadline))
		_ = wsConn.Close()
		return ErrClosed
	}

	if evicted != nil {
		h.logger().Info("wskit: evict local duplicate connection",
			"userID", userID, "clientType", clientType, "tabID", c.tabID, "oldConnID", evicted.connID, "newConnID", c.connID)

		evicted.beginClose(closeFlush, CloseCodeReplaced, "replaced by a newer connection")
	}

	// 注册到集群连接注册表，获取被顶替的旧连接
	if evictedMeta, err := h.registry.Register(context.Background(), c.Meta()); err != nil {
		h.reportError(c, err, "registry register failed")
	} else if evictedMeta != nil && evictedMeta.NodeID != h.nodeID && evictedMeta.ConnID != c.connID {
		// 旧连接在另一台机器上，转发 kick 让对方关闭它
		h.logger().Info("wskit: kick remote zombie connection",
			"oldConnID", evictedMeta.ConnID, "oldNodeID", evictedMeta.NodeID, "newConnID", c.connID, "userID", userID, "clientType", clientType)

		err = h.forwarder.Publish(context.Background(), evictedMeta.NodeID, encodeForward(forwardedPayload{
			Kind:   fwdKindKick,
			ConnID: evictedMeta.ConnID,
			Reason: "replaced by a newer connection",
		}))
		if err != nil {
			h.reportError(c, err, "kick conn on remote node failed")
		}
	}

	go c.writePump()

	// 连接建立后、开始读取消息前执行 OnConnect 回调
	h.invokeConnect(c, r)

	// 启动本连接的 worker 组，消费 jobs 队列消息
	c.workers.Add(h.cfg.HandlerConcurrency)
	for i := 0; i < h.cfg.HandlerConcurrency; i++ {
		go c.runWorker()
	}
	go c.readPump()

	started = true
	return nil
}

// Handle 注册路由处理函数
//
// 客户端发送 {"route":"/api/user/create","data":any} 时，匹配此注册的路由并调用对应 handler
func (h *Hub) Handle(route string, handler Handler) {
	h.router.register(route, handler)
}

// Group 创建路由分组，注册的路由会自动加上统一前缀
//
// 例如：
//
//	g := hub.Group("/api")
//	g.Handle("/user/create", createUser)  // 注册为 "/api/user/create"
func (h *Hub) Group(prefix string) *RouteGroup {
	return &RouteGroup{router: h.router, prefix: prefix}
}

// Count 返回当前连接数
func (h *Hub) Count() int64 { return h.pool.size() }

// NodeID 返回当前 Hub 的节点 ID（集群模式下用于区分不同服务器）
func (h *Hub) NodeID() string { return h.nodeID }

// ConnByID 按连接 ID 取连接，未找到时返回 nil
func (h *Hub) ConnByID(connID string) *Conn { return h.pool.get(connID) }

// Conns 返回本机连接池中所有连接的快照
//
// 只包含本节点连接；返回后连接可能已经被关闭，可用 [Conn.IsSendClosed] 判断
func (h *Hub) Conns() []*Conn {
	conns := make([]*Conn, 0, int(h.pool.size()))
	for _, sh := range h.pool.shards {
		sh.mu.RLock()
		for _, c := range sh.conns {
			conns = append(conns, c)
		}
		sh.mu.RUnlock()
	}
	return conns
}

// ConnByUserClient 返回某用户某客户端的第一条连接
//
// 开启多 tab 时同一客户端可能有多条连接，此处返回第一条，未找到时返回 nil
func (h *Hub) ConnByUserClient(userID, clientType string) *Conn {
	return h.pool.getConnByUserClient(userID, clientType)
}

// ConnsByUserClient 返回某用户某客户端的全部连接（多 tab 时会有多条）
func (h *Hub) ConnsByUserClient(userID, clientType string) []*Conn {
	return h.pool.getByUserClient(userID, clientType)
}

// ConnsByUser 返回某用户当前的所有连接
func (h *Hub) ConnsByUser(userID string) []*Conn { return h.pool.getByUser(userID) }

// 执行回调事件
func (h *Hub) invoke(c *Conn, name string, fn func(*Conn)) {
	if fn == nil {
		return
	}
	defer h.recoverHook(c, name)
	fn(c)
}

// 执行 OnConnect 回调，额外携带握手请求
func (h *Hub) invokeConnect(c *Conn, r *http.Request) {
	fn := h.hooks.OnConnect
	if fn == nil {
		return
	}
	defer h.recoverHook(c, "OnConnect")
	fn(c, r)
}

func (h *Hub) reportError(c *Conn, err error, op ...string) {
	if err == nil {
		return
	}
	fn := h.hooks.OnError
	if fn == nil { // 未配置 OnError 时自行构造日志打印函数
		fn = func(c *Conn, err error) {
			if c == nil {
				h.logger().Error(err.Error(), "nodeID", h.nodeID)
				return
			}
			h.logger().Error(err.Error(), "connID", c.connID, "userID", c.userID, "slot", c.slot)
		}
	}
	if len(op) > 0 && op[0] != "" {
		err = &opError{op: op[0], err: err}
	}
	defer h.recoverHook(c, "OnError", false)
	fn(c, err)
}

// 兜住 panic 异常，附带堆栈通过 OnError 上报
//
// report 默认为 true；显式传 false 时只记录日志、不再上报
func (h *Hub) recoverHook(c *Conn, name string, report ...bool) {
	r := recover()
	if r == nil {
		return
	}
	stack := string(debug.Stack())
	if len(report) == 0 || report[0] {
		h.reportError(c, fmt.Errorf("%v\n%s", r, stack), "panic in "+name)
		return
	}
	if c == nil {
		h.logger().Error("wskit: panic in "+name, "panic", r, "stack", stack)
		return
	}
	h.logger().Error("wskit: panic in "+name, "connID", c.connID, "userID", c.userID, "panic", r, "stack", stack)
}
