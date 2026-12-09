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
	c.CloseWithCode(CloseCodeRemoved, "removed by server")
	return nil
}

// Close 关闭 Hub 并等待所有连接退出
//
// ctx 控制最长等待时间：ctx 结束时返回 ctx.Err()，但连接的清理与转发器关闭仍会在后台继续完成，不会被中断
func (h *Hub) Close(ctx context.Context) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()

	// 关闭全部连接
	h.pool.rangeAll(func(c *Conn) bool {
		c.CloseWithCode(websocket.CloseGoingAway, "server shutting down")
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

	var s errSummary
	matched := 0
	for _, meta := range metas {
		if meta.ClientType != clientType {
			continue
		}
		matched++
		s.add(h.sendMeta(meta, m))
	}
	if matched == 0 {
		return ErrConnNotFound
	}
	return s.Err()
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

	var s errSummary
	for _, meta := range metas {
		s.add(h.sendMeta(meta, m))
	}
	return s.Err()
}

// SendMultiConn 向多个连接发送消息
func (h *Hub) SendMultiConn(connIDs []string, m Message) error {
	var s errSummary
	var remote map[string][]string

	for _, id := range connIDs {
		if c := h.pool.get(id); c != nil {
			s.add(c.Send(m))
			continue
		}
		meta, ok, err := h.registry.LookupByConnID(context.Background(), id)
		if err != nil {
			s.add(err)
			continue
		}
		if !ok || meta.NodeID == h.nodeID {
			// 注册表无记录，或注册在本机却不在连接池，刚关闭的竞态，视为已断开
			s.add(ErrConnNotFound)
			continue
		}
		if remote == nil {
			remote = make(map[string][]string)
		}
		remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
	}

	s.add(h.forwardByNode(remote, m))
	return s.Err()
}

// SendMultiUser 向多个用户的所有在线端发送消息
func (h *Hub) SendMultiUser(userIDs []string, m Message) error {
	var s errSummary
	if _, local := h.registry.(*localRegistry); local {
		for _, uid := range userIDs {
			conns := h.pool.getByUser(uid)
			if len(conns) == 0 {
				s.add(ErrConnNotFound)
				continue
			}
			for _, c := range conns {
				s.add(c.Send(m))
			}
		}
		return s.Err()
	}

	var remote map[string][]string
	for _, uid := range userIDs {
		metas, err := h.registry.LookupByUser(context.Background(), uid)
		if err != nil {
			s.add(err)
			continue
		}
		if len(metas) == 0 {
			s.add(ErrConnNotFound)
			continue
		}
		for _, meta := range metas {
			if meta.NodeID == h.nodeID {
				if c := h.pool.get(meta.ConnID); c != nil {
					s.add(c.Send(m))
				} else {
					s.add(ErrConnNotFound)
				}
				continue
			}
			if remote == nil {
				remote = make(map[string][]string)
			}
			remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
		}
	}

	s.add(h.forwardByNode(remote, m))
	return s.Err()
}

// SendFilter 向本机满足条件的连接发送消息
func (h *Hub) SendFilter(m Message, pred func(*Conn) bool) error {
	var s errSummary
	h.pool.rangeAll(func(c *Conn) bool {
		if pred == nil || pred(c) {
			s.add(c.Send(m))
		}
		return true
	})
	return s.Err()
}

// SendAll 向集群所有连接广播消息
//
// 先向本机所有连接投递，再通过 IForwarder 广播到其它节点
func (h *Hub) SendAll(m Message) error {
	var s errSummary

	// 1. 本机广播
	h.pool.rangeAll(func(c *Conn) bool {
		s.add(c.Send(m))
		return true
	})

	// 单机模式无需编码与跨节点广播，避免无谓的序列化分配
	if _, noop := h.forwarder.(noopForwarder); noop {
		return s.Err()
	}

	// 2. 跨节点广播
	payload := encodeForward(forwardedPayload{
		Kind:    fwdKindMessage,
		All:     true,
		Origin:  h.nodeID,
		MsgType: m.Type,
		Data:    m.Data,
	})
	s.add(h.forwarder.Broadcast(context.Background(), payload))

	return s.Err()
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
	var s errSummary
	for _, c := range conns {
		s.add(c.Send(m))
	}
	return s.Err()
}

// 移出连接池、关闭底层连接、关闭通知
func (h *Hub) remove(c *Conn) {
	info := c.closeState.Load()
	if info == nil {
		natural := &closeInfo{mode: closeNatural}
		if c.closeState.CompareAndSwap(nil, natural) {
			info = natural
		} else {
			info = c.closeState.Load()
		}
	}
	h.pool.remove(c)
	// 从集群注册表注销
	if err := h.registry.Unregister(context.Background(), c.connID); err != nil {
		h.logger().Warn("wskit: registry unregister failed", "err", err, "connID", c.connID)
	}

	switch info.mode {
	case closeGraceful:
		h.closeGraceful(c, info)
	case closeFlush:
		// 立即拒绝发送并关闭任务队列
		c.sendClosed.Store(true)
		close(c.jobs)

		select {
		case c.out <- Message{Type: websocket.CloseMessage, Data: info.payload}:
		case <-c.writeDone: // 防止写协程已退出时仍向 out 发送消息造成永久阻塞
		}

		// 等关闭帧真正写出后再释放 socket，避免把关闭帧截断
		<-c.writeDone
		_ = c.ws.Close()

		go func() {
			c.workers.Wait()
			h.invoke(c, "OnClose", h.hooks.OnClose)
			h.wg.Done()
		}()
	default: // closeForced / closeNatural：绕过 out 直接写关闭帧，丢弃队列中剩余消息
		c.sendClosed.Store(true)
		close(c.jobs)

		if info.payload != nil {
			_ = c.ws.WriteControl(websocket.CloseMessage, info.payload, time.Now().Add(h.cfg.WriteDeadline))
		}
		close(c.writeStop)

		// 先关 socket 打断可能卡住的 WriteMessage，再等写协程退出
		_ = c.ws.Close()
		<-c.writeDone

		go func() {
			c.workers.Wait()
			h.invoke(c, "OnClose", h.hooks.OnClose)
			h.wg.Done()
		}()
	}
}

// 优雅关闭：先排空 jobs，再排空 out 并写出关闭帧
func (h *Hub) closeGraceful(c *Conn, info *closeInfo) {
	close(c.jobs)

	workersDone := make(chan struct{})
	go func() { // 新开协程等待 worker 退出，让监听 worker 执行超时能同时运行
		c.workers.Wait()
		close(workersDone)
	}()

	timer := time.NewTimer(h.cfg.CloseTimeout)
	defer timer.Stop()

	select {
	case <-workersDone: // 正常排空，走优雅路径
		c.sendClosed.Store(true)

		select {
		case c.out <- Message{Type: websocket.CloseMessage, Data: info.payload}:
		case <-c.writeDone: // 防止写协程已退出时仍向 out 发送消息造成永久阻塞
		}

		// 等待 writePump 写出关闭帧后退出
		<-c.writeDone

		_ = c.ws.Close()
		h.invoke(c, "OnClose", h.hooks.OnClose)
		h.wg.Done()
	case <-timer.C: // 超时，走强制关闭路径
		h.logger().Warn("wskit: graceful close drain timeout, force close",
			"connID", c.connID, "userID", c.userID, "timeout", h.cfg.CloseTimeout)

		c.sendClosed.Store(true)
		if info.payload != nil {
			deadline := time.Now().Add(min(h.cfg.WriteDeadline, h.cfg.CloseTimeout))
			_ = c.ws.WriteControl(websocket.CloseMessage, info.payload, deadline)
		}
		// 通知 writePump 立即退出，丢弃 out 中剩余消息
		close(c.writeStop)
		_ = c.ws.Close()

		// 等待 writePump 退出
		<-c.writeDone

		go func() { // 新开协程继续等待 worker 退出
			<-workersDone
			h.invoke(c, "OnClose", h.hooks.OnClose)
			h.wg.Done()
		}()
	}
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
