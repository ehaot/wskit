package wskit

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"sync"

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

	wg sync.WaitGroup

	registry            IConnRegistry // 集群模式下连接的注册表
	forwarder           IForwarder    // 集群模式下消息的转发器
	forwarderSubscribed bool          // 是否已向集群消息转发器完成订阅

	mu     sync.RWMutex
	closed bool // 表示 Hub 已关闭，不再接收新连接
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
			ReadBufferSize:    1024,
			WriteBufferSize:   1024,
			EnableCompression: true,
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

	if evicted := h.pool.add(c); evicted != nil {
		h.logger().Info("wskit: evict local duplicate connection",
			"userID", userID, "clientType", clientType, "tabID", c.tabID, "oldConnID", evicted.connID, "newConnID", c.connID)

		_ = evicted.CloseWithCode(CloseCodeReplaced, "replaced by a newer connection")
	}

	// 注册到集群连接注册表，获取被顶替的旧连接
	if evictedMeta, err := h.registry.Register(context.Background(), c.Meta()); err != nil {
		h.logger().Error("wskit: registry register failed", "err", err, "connID", c.connID)
	} else if evictedMeta != nil && evictedMeta.NodeID != h.nodeID && evictedMeta.ConnID != c.connID {
		// 旧连接在另一台机器上，转发 kick 让对方关闭它
		h.logger().Info("wskit: kick remote zombie connection",
			"oldConnID", evictedMeta.ConnID, "oldNodeID", evictedMeta.NodeID, "newConnID", c.connID, "userID", userID, "clientType", clientType)

		_ = h.forwarder.Publish(context.Background(), evictedMeta.NodeID, encodeForward(forwardedPayload{
			Kind:   fwdKindKick,
			ConnID: evictedMeta.ConnID,
			Reason: "replaced by a newer connection",
		}))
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

// Remove 主动移除本机上的指定连接
func (h *Hub) Remove(connID string) error {
	c := h.pool.get(connID)
	if c == nil {
		return ErrConnNotFound
	}
	return c.CloseWithCode(CloseCodeRemoved, "removed by server")
}

// Close 关闭 Hub 并等待所有连接退出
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

// NodeID 返回当前 Hub 的节点 ID（集群模式下用于区分不同服务器）
func (h *Hub) NodeID() string { return h.nodeID }

// ConnByID 按连接 ID 取连接，未找到时返回 nil
func (h *Hub) ConnByID(connID string) *Conn { return h.pool.get(connID) }

// Conns 返回本机连接池中所有连接的快照
//
// 只包含本节点连接；返回后连接可能已经被关闭，可用 [Conn.IsClosed] 判断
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

// SendConn 向单个连接发送消息
//
// 先查本机连接池，找不到再查 registry 定位目标节点并转发
func (h *Hub) SendConn(connID string, m Message) error {
	// 1. 本机直发
	if c := h.pool.get(connID); c != nil {
		return c.Send(m)
	}

	// 2. 查 registry 定位目标节点
	meta, ok, err := h.registry.LookupByConnID(context.Background(), connID)
	if err != nil {
		return err
	}
	if !ok {
		return ErrConnNotFound
	}
	if meta.NodeID == h.nodeID {
		// 注册在本机但连接池没有——竞态，刚关闭的竞态，视为已断开
		return ErrConnNotFound
	}

	// 3. 转发到目标节点
	return h.forwarder.Publish(context.Background(), meta.NodeID, encodeForward(forwardedPayload{
		Kind:    fwdKindMessage,
		ConnID:  connID,
		MsgType: m.Type,
		Data:    m.Data,
	}))
}

// SendUserClient 向某用户某客户端的所有连接发送消息
//
// 开启多 tab 时该客户端可能同时存在多条连接(每个标签页一条)，全部都会收到
func (h *Hub) SendUserClient(userID, clientType string, m Message) error {
	if _, ok := h.registry.(*localRegistry); ok {
		conns := h.pool.getByUserClient(userID, clientType)
		return h.sendLocalConns(conns, m)
	}

	metas, err := h.registry.LookupByUser(context.Background(), userID)
	if err != nil {
		return err
	}

	var errs []error
	matched := 0
	for _, meta := range metas {
		if meta.ClientType != clientType {
			continue
		}
		matched++
		if err := h.sendMeta(meta, m); err != nil {
			errs = append(errs, err)
		}
	}
	if matched == 0 {
		return ErrConnNotFound
	}
	return errors.Join(errs...)
}

// SendUser 向某用户的所有在线端发送消息(多端同时在线时都会收到)
func (h *Hub) SendUser(userID string, m Message) error {
	if _, ok := h.registry.(*localRegistry); ok {
		conns := h.pool.getByUser(userID)
		return h.sendLocalConns(conns, m)
	}

	metas, err := h.registry.LookupByUser(context.Background(), userID)
	if err != nil {
		return err
	}
	if len(metas) == 0 {
		return ErrConnNotFound
	}

	var errs []error
	for _, meta := range metas {
		if err := h.sendMeta(meta, m); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// SendMultiConn 向多个连接发送消息
func (h *Hub) SendMultiConn(connIDs []string, m Message) error {
	var errs []error
	var remote map[string][]string

	for _, id := range connIDs {
		if c := h.pool.get(id); c != nil {
			if err := c.Send(m); err != nil {
				errs = append(errs, err)
			}
			continue
		}
		meta, ok, err := h.registry.LookupByConnID(context.Background(), id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !ok || meta.NodeID == h.nodeID {
			// 注册表无记录，或注册在本机却不在连接池，刚关闭的竞态，视为已断开
			errs = append(errs, ErrConnNotFound)
			continue
		}
		if remote == nil {
			remote = make(map[string][]string)
		}
		remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
	}

	errs = append(errs, h.forwardByNode(remote, m))
	return errors.Join(errs...)
}

// SendMultiUser 向多个用户的所有在线端发送消息
func (h *Hub) SendMultiUser(userIDs []string, m Message) error {
	var errs []error
	var remote map[string][]string

	for _, uid := range userIDs {
		metas, err := h.registry.LookupByUser(context.Background(), uid)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if len(metas) == 0 {
			errs = append(errs, ErrConnNotFound)
			continue
		}
		for _, meta := range metas {
			if meta.NodeID == h.nodeID {
				if c := h.pool.get(meta.ConnID); c != nil {
					if err := c.Send(m); err != nil {
						errs = append(errs, err)
					}
				} else {
					errs = append(errs, ErrConnNotFound)
				}
				continue
			}
			if remote == nil {
				remote = make(map[string][]string)
			}
			remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
		}
	}

	errs = append(errs, h.forwardByNode(remote, m))
	return errors.Join(errs...)
}

// SendFilter 向本机满足条件的连接发送消息
func (h *Hub) SendFilter(m Message, pred func(*Conn) bool) error {
	var errs []error
	h.pool.rangeAll(func(c *Conn) bool {
		if pred == nil || pred(c) {
			if err := c.Send(m); err != nil {
				errs = append(errs, err)
			}
		}
		return true
	})
	return errors.Join(errs...)
}

// SendAll 向集群所有连接广播消息
//
// 先向本机所有连接投递，再通过 IForwarder 广播到其它节点
func (h *Hub) SendAll(m Message) error {
	var errs []error

	// 1. 本机广播
	h.pool.rangeAll(func(c *Conn) bool {
		if err := c.Send(m); err != nil {
			errs = append(errs, err)
		}
		return true
	})

	// 单机模式无需编码与跨节点广播，避免无谓的序列化分配
	if _, noop := h.forwarder.(noopForwarder); noop {
		return errors.Join(errs...)
	}

	// 2. 跨节点广播
	payload := encodeForward(forwardedPayload{
		Kind:    fwdKindMessage,
		All:     true,
		Origin:  h.nodeID,
		MsgType: m.Type,
		Data:    m.Data,
	})
	if err := h.forwarder.Broadcast(context.Background(), payload); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

// 向一条 ConnMeta 对应的连接发送消息：本机直发或跨节点转发
func (h *Hub) sendMeta(meta ConnMeta, m Message) error {
	if meta.NodeID == h.nodeID {
		// 本机连接
		if c := h.pool.get(meta.ConnID); c != nil {
			return c.Send(m)
		}
		return ErrConnNotFound
	}

	// 跨节点转发
	return h.forwarder.Publish(context.Background(), meta.NodeID, encodeForward(forwardedPayload{
		Kind:    fwdKindMessage,
		ConnID:  meta.ConnID,
		MsgType: m.Type,
		Data:    m.Data,
	}))
}

// 向本地连接发送消息
func (h *Hub) sendLocalConns(conns []*Conn, m Message) error {
	if len(conns) == 0 {
		return ErrConnNotFound
	}
	var errs []error
	for _, c := range conns {
		if err := c.Send(m); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// 移出连接池、关闭底层连接、关闭通知
func (h *Hub) remove(c *Conn) {
	c.closed.Store(true)
	h.pool.remove(c)

	// 从集群注册表注销
	if err := h.registry.Unregister(context.Background(), c.connID); err != nil {
		h.logger().Warn("wskit: registry unregister failed", "err", err, "connID", c.connID)
	}

	close(c.done)
	_ = c.ws.Close()

	// 关闭任务队列并等待全部 worker 处理完残留任务后退出
	close(c.jobs)
	c.workers.Wait()

	h.invoke(c, "OnClose", h.hooks.OnClose)

	h.wg.Done()
}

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

// 兜住回调 panic，记录日志并通过 OnError 上报
func (h *Hub) recoverHook(c *Conn, name string) {
	r := recover()
	if r == nil {
		return
	}

	h.logger().Error("wskit: panic in callback",
		"callback", name, "connID", c.connID, "userID", c.userID, "panic", r, "stack", string(debug.Stack()))

	h.reportError(c, fmt.Errorf("wskit: panic in %s: %v", name, r))
}

func (h *Hub) reportError(c *Conn, err error) {
	if err != nil && h.hooks.OnError != nil {
		h.hooks.OnError(c, err)
	}
}
