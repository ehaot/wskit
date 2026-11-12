package wskit

import (
	"net/http"

	"github.com/gorilla/websocket"
)

// Hub 是工具库的核心类型，负责升级连接、管理连接池并分发消息
type Hub struct {
	nodeID string

	log Logger

	cfg config

	router *router // 消息路由表——路由数据

	upgrader *websocket.Upgrader

	hooks Hooks

	pool *pool

	// tabID 解析浏览器标签页 ID，仅对开启多 tab 的客户端调用
	tabID func(*http.Request) string

	clientType func(*http.Request) string

	registry  ConnRegistry
	forwarder Forwarder
}

// Upgrade 将 HTTP 请求升级为 WebSocket 连接
// 升级失败返回
func (h *Hub) Upgrade(w http.ResponseWriter, r *http.Request) error {
	// 连接前的认证事件
	var userId string
	if h.hooks.OnConnAuthn != nil {
		uid, err := h.hooks.OnConnAuthn(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return err
		}
		userId = uid
	}

	wsConn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return err
	}

	c := newConn(h, wsConn, r, userId)

	go c.writePump()
	go c.runWorker()
	go c.readPump()

	return nil
}

// 设置 Origin，配置跨域请求
func (h *Hub) SetOrigin(fn func(r *http.Request) bool) {
	h.upgrader.CheckOrigin = fn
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
