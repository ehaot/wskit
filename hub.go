package wskit

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"runtime/debug"
	"sync"

	"github.com/gorilla/websocket"
)

// Hub 是工具库的核心类型，负责升级连接、管理连接池并分发消息
type Hub struct {
	nodeID string // 节点ID

	log Logger

	cfg config

	router *router // 消息路由表——路由数据

	upgrader *websocket.Upgrader

	hooks Hooks

	pool *pool

	// tabID 解析浏览器标签页 ID，仅对开启多 tab 的客户端调用
	tabID func(*http.Request) string

	clientType func(*http.Request) string

	mu     sync.RWMutex
	closed bool // 表示 Hub 已关闭，不再接收新连接
	wg     sync.WaitGroup

	registry  IConnRegistry // 集群模式下连接的注册表
	forwarder IForwarder    // 集群模式下消息的转发器
}

// 创建 Hub 实例
func New(opts ...Option) *Hub {
	h := &Hub{
		nodeID:    rand.Text(),
		cfg:       defaultConfig(),
		pool:      newPool(),
		router:    newRouter(),
		forwarder: noopForwarder{},
	}

	h.upgrader = &websocket.Upgrader{
		ReadBufferSize:  h.cfg.readBufferSize,
		WriteBufferSize: h.cfg.writeBufferSize,
	}

	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}

	if h.registry == nil {
		h.registry = &localRegistry{hub: h}
	}
	if h.clientType == nil {
		h.clientType = defaultClientType
	}
	if h.tabID == nil {
		h.tabID = defaultTabID
	}

	// 订阅跨节点转发消息
	_ = h.forwarder.Subscribe(context.Background(), h.nodeID, h.handleForwarded)

	return h

}

// Upgrade 将 HTTP 请求升级为 WebSocket 连接
// 升级失败返回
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

	wsConn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return err // gorilla 内部已写出错误响应，所以直接返回
	}

	c := newConn(h, wsConn, r, userID, clientType)

	if evicted := h.pool.add(c); evicted != nil {
		h.logger().Info("wskit: evict local duplicate connection",
			"userID", userID, "clientType", clientType, "tabID", c.TabID, "oldConnID", evicted.ConnID, "newConnID", c.ConnID)
		_ = evicted.CloseWithCode(CloseCodeReplaced, "replaced by a newer connection")
	}

	// 注册到集群连接注册表，获取被顶替的旧连接（可能在别的节点上）。
	meta := ConnMeta{
		ConnID:     c.ConnID,
		UserID:     userID,
		ClientType: clientType,
		TabID:      c.TabID,
		Slot:       c.slot,
		NodeID:     h.nodeID,
		Epoch:      c.epoch,
	}
	if evictedMeta, err := h.registry.Register(context.Background(), meta); err != nil {
		h.logger().Error("wskit: registry register failed", "err", err, "connID", c.ConnID)
	} else if evictedMeta != nil && evictedMeta.NodeID != h.nodeID && evictedMeta.ConnID != c.ConnID {
		// 旧连接在另一台机器上——发 kick 让对方关闭它
		h.logger().Info("wskit: kick remote zombie connection",
			"oldConnID", evictedMeta.ConnID, "oldNodeID", evictedMeta.NodeID, "newConnID", c.ConnID, "userID", userID, "clientType", clientType)

		_ = h.forwarder.Publish(context.Background(), evictedMeta.NodeID, encodeForward(ForwardedPayload{
			Kind:   FwdKindKick,
			ConnID: evictedMeta.ConnID,
			Reason: "replaced by a newer connection",
		}))
	}

	go c.writePump()

	c.workers.Add(h.cfg.handlerConcurrency)
	for i := 0; i < h.cfg.handlerConcurrency; i++ {
		go c.runWorker()
	}

	go c.readPump()

	started = true

	h.logger().Debug("wskit: connection established",
		"connID", c.ConnID, "userID", userID, "clientType", clientType, "tabID", c.TabID, "remote", c.RemoteAddr(), "nodeID", h.nodeID)

	return nil
}

// 设置 Origin，配置跨域请求
func (h *Hub) SetOrigin(fn func(r *http.Request) bool) {
	h.upgrader.CheckOrigin = fn
}

func (h *Hub) SetClientType(fn func(r *http.Request) string) {
	h.clientType = fn
}

func (h *Hub) SetTabID(fn func(r *http.Request) string) {
	h.tabID = fn
}

// Handle 注册路由处理函数
//
// 客户端发送 {"route":"/api/user/create","data":{...}} 时，
// 会匹配此注册的路由并调用对应 handler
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

// Remove 主动移除本机上的指定连接
func (h *Hub) Remove(connID string) error {
	c := h.pool.get(connID)
	if c == nil {
		return ErrConnNotFound
	}
	return c.CloseWithCode(CloseCodeRemoved, "removed by server")
}

//	Close 关闭 Hub 并等待所有连接退出
//
// ctx 控制最长等待时间：ctx 结束时返回 ctx.Err()，但连接的清理与转发器关闭仍会在后台继续完成，不会被中断
//
// 传 nil 等价于 [context.Background]，即一直等到所有连接退出
func (h *Hub) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()

	// 关闭全部连接
	h.pool.rangeAll(func(c *Conn) bool {
		_ = c.CloseWithCode(websocket.CloseGoingAway, "server shutting down")
		return true
	})

	done := make(chan struct{})
	go func() {
		h.wg.Wait() // 等待所有连接完成拆除后再关闭转发器，避免写协程向已关闭的转发器续期
		_ = h.forwarder.Close()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Count 返回当前连接数
func (h *Hub) Count() int64 { return h.pool.size() }

// ConnByID 按连接 ID 取连接，未找到时返回 nil
func (h *Hub) ConnByID(connID string) *Conn { return h.pool.get(connID) }

// ConnByUserClient 返回某用户某客户端的第一条连接
//
// 开启多 tab 时同一客户端可能有多条连接，此处返回第一条
// 未找到时返回 nil
func (h *Hub) ConnByUserClient(userID, clientType string) *Conn {
	return h.pool.getConnByUserClient(userID, clientType)
}

// ConnsByUserClient 返回某用户某客户端的全部连接（多 tab 时会有多条）
func (h *Hub) ConnsByUserClient(userID, clientType string) []*Conn {
	return h.pool.getByUserClient(userID, clientType)
}

// getByUser 返回某用户当前的所有连接
func (h *Hub) ConnsByUser(userID string) []*Conn { return h.pool.getByUser(userID) }

// NodeID 返回当前 Hub 的节点 ID（集群模式下用于区分不同服务器）
func (h *Hub) NodeID() string { return h.nodeID }

// handleForwarded 处理从其它节点转发过来的消息
//
// 收到转发消息后只在本地连接池中投递，不再二次转发
func (h *Hub) handleForwarded(payload []byte) {
	p, err := decodeForward(payload)
	if err != nil {
		h.logger().Debug("wskit: failed to decode forwarded payload", "err", err)
		return
	}

	switch p.Kind {
	case FwdKindKick: // 关闭本机上对应的僵尸连接
		// kick：。
		if c := h.pool.get(p.ConnID); c != nil {
			h.logger().Info("wskit: kicking zombie connection", "connID", p.ConnID, "reason", p.Reason)
			_ = c.CloseWithCode(CloseCodeReplaced, p.Reason)
		}

	case FwdKindMessage: // 向本地连接投递消息
		m := Message{Type: p.MsgType, Data: p.Data}
		if p.All {
			if p.Origin == h.nodeID {
				return
			}
			// 广播到本机所有连接
			h.pool.rangeAll(func(c *Conn) bool {
				_ = c.Send(m)
				return true
			})
			return
		}

		if p.ConnID != "" { // 单发
			if c := h.pool.get(p.ConnID); c != nil {
				_ = c.Send(m)
			}
		}

		for _, id := range p.ConnIDs { // 批量转发
			if c := h.pool.get(id); c != nil {
				_ = c.Send(m)
			}
		}
	}
}

// remove 移出连接池、关闭底层连接、关闭通知
func (h *Hub) remove(c *Conn) {
	c.closed.Store(true)
	h.pool.remove(c)

	// 从集群注册表注销
	if err := h.registry.Unregister(context.Background(), c.ConnID, c.epoch); err != nil {
		h.logger().Debug("wskit: registry unregister failed", "err", err, "connID", c.ConnID)
	}

	close(c.done)
	_ = c.ws.Close()

	// 关闭任务队列并等待全部 worker 处理完残留任务后退出
	close(c.jobs)
	c.workers.Wait()

	if h.hooks.OnClose != nil {
		h.invoke(c, "OnClose", h.hooks.OnClose)
	}
	h.logger().Debug("wskit: connection removed", "connID", c.ConnID, "userID", c.UserID, "clientType", c.ClientType)

	h.wg.Done()
}

// invoke 执行回调事件
func (h *Hub) invoke(c *Conn, name string, fn func(*Conn)) {
	defer func() {
		if r := recover(); r != nil {
			h.logger().Error("wskit: panic in callback",
				"callback", name, "connID", c.ConnID, "userID", c.UserID, "panic", r, "stack", string(debug.Stack()))

			h.reportError(c, fmt.Errorf("wskit: panic in %s: %v", name, r))
		}
	}()

	fn(c)
}

func (h *Hub) reportError(c *Conn, err error) {
	if err != nil && h.hooks.OnError != nil {
		h.hooks.OnError(c, err)
	}
}
