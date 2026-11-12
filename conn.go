package wskit

import (
	"crypto/rand"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"
)

// Conn 表示一条已建立的 WebSocket 连接
type Conn struct {
	ConnID     string        // 连接的唯一标识
	UserID     string        // 连接所属用户，匿名连接为空
	ClientType string        // 客户端类型
	TabID      string        // 浏览器标签页标识
	Request    *http.Request // 升级前的 HTTP 请求

	ws *websocket.Conn

	hub *Hub

	keys sync.Map // 连接级自定义数据
}

func newConn(h *Hub, ws *websocket.Conn, r *http.Request, userID string) *Conn {
	c := &Conn{
		ConnID:     rand.Text(),
		UserID:     userID,
		ClientType: h.clientType(r),
		Request:    r,
		hub:        h,
		ws:         ws,
	}

	return c
}

// RemoteAddr 返回客户端地址
func (c *Conn) RemoteAddr() string {
	return c.ws.RemoteAddr().String()
}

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

func (c *Conn) writePump() {

}

func (c *Conn) readPump() {

}

func (c *Conn) runWorker() {

}
