package wskit

// Handler 路由消息的处理函数
type Handler func(*Context)

// router 路由表
type router map[string]Handler

func newRouter() router {
	return make(router)
}

// 注册一个路由处理函数
func (r router) register(route string, h Handler) {
	r[route] = h
}

// 查找路由处理函数，未找到时返回 nil
func (r router) lookup(route string) Handler {
	return r[route]
}

// 判断路由表是否为空
func (r router) empty() bool {
	return len(r) == 0
}

// RouteGroup 路由分组，注册的路由会自动加上统一前缀
type RouteGroup struct {
	router router
	prefix string
}

// Handle 在当前分组下注册路由处理函数
func (g *RouteGroup) Handle(route string, h Handler) {
	g.router.register(g.prefix+route, h)
}
