// 单机模式示例。
//
// 启动服务端后直接用浏览器打开 http://127.0.0.1:8080 即可作为客户端对接：
//
//	go run ./single -addr :8080
//
// 页面里可以连接/断开、广播、私聊、查询自己的连接信息。
// 也可以开多个浏览器标签页，用不同的用户 ID 互相聊天。
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ehaot/wskit"
)

// indexHTML 浏览器端页面，随二进制一起编译
//
//go:embed index.html
var indexHTML []byte

// chatMessage 服务端下发给客户端的消息体
type chatMessage struct {
	Type   string `json:"type,omitempty"`
	From   string `json:"from,omitempty"`
	To     string `json:"to,omitempty"`
	NodeID string `json:"nodeId,omitempty"`
	ConnID string `json:"connId,omitempty"`
	Text   string `json:"text,omitempty"`
	Error  string `json:"error,omitempty"`
	Count  int64  `json:"count,omitempty"`
}

func main() {
	addr := flag.String("addr", ":8080", "HTTP 监听地址")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	// 单机模式无需注入 Registry / Forwarder，库内置本地实现
	hub := wskit.NewWithConfig(wskit.Config{
		PingPeriod:   20 * time.Second,
		ReadDeadline: 60 * time.Second,
	})
	hub.SetLogger(logger)

	hub.SetHooks(wskit.Hooks{
		// 握手前认证：必须带 ?user=<用户ID>&token=demo
		OnConnAuthn: func(r *http.Request) (string, error) {
			userID := r.URL.Query().Get("user")
			if userID == "" {
				return "", errors.New("缺少 user 参数")
			}
			if r.URL.Query().Get("token") != "demo" {
				return "", errors.New("token 无效")
			}
			return userID, nil
		},
		OnConnect: func(c *wskit.Conn, _ *http.Request) {
			slog.Info("连接建立", "connID", c.ConnID(), "userID", c.UserID(), "addr", c.RemoteAddr())
			sendJSON(c, chatMessage{Type: "welcome", From: "server", ConnID: c.ConnID()})
		},
		OnClose: func(c *wskit.Conn) {
			slog.Info("连接关闭", "connID", c.ConnID(), "userID", c.UserID())
		},
		// 不含 route 字段的普通文本帧，原样回显
		OnMessage: func(c *wskit.Conn, b []byte) {
			_ = c.SendText("echo: " + string(b))
		},
		// 含 route 字段但路由未命中
		OnUnrouted: func(c *wskit.Conn, route string, _ json.RawMessage) {
			sendJSON(c, chatMessage{Type: "error", Error: "未注册的路由: " + route})
		},
		OnError: func(c *wskit.Conn, err error) {
			slog.Warn("连接异常", "connID", c.ConnID(), "err", err)
		},
	})

	// 广播：发送给本机全部连接
	hub.Handle("/chat/send", func(ctx *wskit.Context) {
		var in struct {
			Text string `json:"text"`
		}
		if err := ctx.Bind(&in); err != nil || in.Text == "" {
			sendJSON(ctx.Conn, chatMessage{Type: "error", Error: "text 不能为空"})
			return
		}
		_ = hub.SendAll(mustJSON(chatMessage{Type: "chat", From: ctx.UserID(), ConnID: ctx.ConnID(), Text: in.Text}))
	})

	// 私聊：发送给指定用户的所有在线连接
	hub.Handle("/chat/private", func(ctx *wskit.Context) {
		var in struct {
			To   string `json:"to"`
			Text string `json:"text"`
		}
		if err := ctx.Bind(&in); err != nil || in.To == "" || in.Text == "" {
			sendJSON(ctx.Conn, chatMessage{Type: "error", Error: "to/text 不能为空"})
			return
		}
		if err := hub.SendUser(in.To, mustJSON(chatMessage{Type: "private", From: ctx.UserID(), To: in.To, Text: in.Text})); err != nil {
			sendJSON(ctx.Conn, chatMessage{Type: "error", Error: "发送失败: " + err.Error()})
			return
		}
		sendJSON(ctx.Conn, chatMessage{Type: "ok", To: in.To, Text: in.Text})
	})

	// 查询自身连接信息
	hub.Handle("/chat/me", func(ctx *wskit.Context) {
		sendJSON(ctx.Conn, chatMessage{
			Type:   "me",
			From:   ctx.UserID(),
			ConnID: ctx.ConnID(),
			NodeID: hub.NodeID(),
			Count:  hub.Count(),
		})
	})

	mux := http.NewServeMux()

	// 浏览器客户端页面
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(indexHTML)
	})

	// WebSocket 升级入口
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		if err := hub.Upgrade(w, r); err != nil {
			slog.Warn("升级连接失败", "err", err)
		}
	})

	// HTTP 主动推送给指定用户
	mux.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		userID := r.URL.Query().Get("user")
		text := r.URL.Query().Get("text")
		if userID == "" || text == "" {
			http.Error(w, "user/text 不能为空", http.StatusBadRequest)
			return
		}
		if err := hub.SendUser(userID, mustJSON(chatMessage{Type: "push", From: "server", To: userID, Text: text})); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})

	// HTTP 主动广播给本机全部连接
	mux.HandleFunc("/api/broadcast", func(w http.ResponseWriter, r *http.Request) {
		text := r.URL.Query().Get("text")
		if text == "" {
			http.Error(w, "text 不能为空", http.StatusBadRequest)
			return
		}
		if err := hub.SendAll(mustJSON(chatMessage{Type: "broadcast", From: "server", Text: text})); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})

	srv := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP 服务异常", "err", err)
			os.Exit(1)
		}
	}()
	slog.Info("单机示例已启动，浏览器访问即可作为客户端", "addr", *addr, "nodeID", hub.NodeID())

	// 等待退出信号后优雅关闭
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	_ = hub.Close(shutdownCtx)
	slog.Info("服务端已退出")
}

// mustJSON 把消息序列化为文本帧，示例中的结构体不会序列化失败
func mustJSON(v any) wskit.Message {
	m, err := wskit.JSON(v)
	if err != nil {
		panic(err)
	}
	return m
}

// sendJSON 向连接发送 JSON 消息
func sendJSON(c *wskit.Conn, v any) {
	if err := c.SendJSON(v); err != nil {
		slog.Warn("发送失败", "connID", c.ConnID(), "err", err)
	}
}
