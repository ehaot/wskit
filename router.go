package wskit

import "sync"

// Handler 路由消息的处理函数
type Handler func(*Context)

// router 路由表
type router struct {
	mu sync.RWMutex
	m  map[string]Handler
}

// newRouter 创建一个新的路由表
func newRouter() *router {
	return &router{m: make(map[string]Handler)}
}

// register 注册一个路由处理函数
func (r *router) register(route string, h Handler) {
	r.mu.Lock()
	r.m[route] = h
	r.mu.Unlock()
}

// lookup 查找路由处理函数，未找到返回 nil
func (r *router) lookup(route string) Handler {
	r.mu.RLock()
	if h, ok := r.m[route]; ok {
		r.mu.RUnlock()
		return h
	}
	r.mu.RUnlock()
	return nil
}

// RouteGroup 是路由分组，注册的路由会自动加上统一前缀
type RouteGroup struct {
	router *router
	prefix string
}

// Handle 在当前分组下注册路由处理函数
func (g *RouteGroup) Handle(route string, h Handler) {
	g.router.register(g.prefix+route, h)
}
