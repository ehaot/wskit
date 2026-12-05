// 与 Gin 结合的示例。
//
// 思路：Gin 负责路由、中间件鉴权和普通 HTTP 接口，wskit.Hub 只负责 WebSocket
// 握手升级与消息分发。鉴权在 Gin 中间件里完成后，通过 request context 把用户 ID
// 传给 Hub 的 OnConnAuthn 回调。
//
// 启动后直接用浏览器打开 http://127.0.0.1:8080 即可作为客户端对接：
//
//	go run ./gin -addr :8080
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
	"github.com/gin-gonic/gin"
)

// indexHTML 浏览器端页面，随二进制一起编译
//
//go:embed index.html
var indexHTML []byte

// userIDCtxKey 用于在 request context 中传递 gin 中间件解析出的用户 ID
type userIDCtxKey struct{}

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

	// 1. 创建 Hub（单机模式，无需注入 Registry / Forwarder）
	hub := wskit.NewWithConfig(wskit.Config{
		PingPeriod:   20 * time.Second,
		ReadDeadline: 60 * time.Second,
	})
	hub.SetLogger(logger)

	// OnConnAuthn 只从 gin 中间件写入的 context 中取用户 ID，不重复做鉴权
	hub.SetHooks(wskit.Hooks{
		OnConnAuthn: func(r *http.Request) (string, error) {
			userID, _ := r.Context().Value(userIDCtxKey{}).(string)
			if userID == "" {
				return "", errors.New("未通过 gin 中间件鉴权")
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
		OnMessage: func(c *wskit.Conn, b []byte) {
			_ = c.SendText("echo: " + string(b))
		},
		OnUnrouted: func(c *wskit.Conn, route string, _ json.RawMessage) {
			sendJSON(c, chatMessage{Type: "error", Error: "未注册的路由: " + route})
		},
		OnError: func(c *wskit.Conn, err error) {
			slog.Warn("连接异常", "connID", c.ConnID(), "err", err)
		},
	})

	// 2. 注册业务路由（与 HTTP 框架无关）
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
	hub.Handle("/chat/me", func(ctx *wskit.Context) {
		sendJSON(ctx.Conn, chatMessage{
			Type:   "me",
			From:   ctx.UserID(),
			ConnID: ctx.ConnID(),
			NodeID: hub.NodeID(),
			Count:  hub.Count(),
		})
	})

	// 3. 用 Gin 组装 HTTP 服务
	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery())

	// 浏览器客户端页面
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", indexHTML)
	})

	// WebSocket 握手交给 Hub 完成，中转之前先过 gin 中间件
	r.GET("/ws", authMiddleware(), func(c *gin.Context) {
		if err := hub.Upgrade(c.Writer, c.Request); err != nil {
			// 鉴权失败时 Hub 已写出 401；升级失败时 gorilla 也已写出错误响应
			slog.Warn("升级连接失败", "err", err)
		}
	})

	api := r.Group("/api")
	{
		api.GET("/send", func(c *gin.Context) {
			userID := c.Query("user")
			text := c.Query("text")
			if userID == "" || text == "" {
				c.JSON(http.StatusBadRequest, gin.H{"error": "user/text 不能为空"})
				return
			}
			if err := hub.SendUser(userID, mustJSON(chatMessage{Type: "push", From: "server", To: userID, Text: text})); err != nil {
				c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})

		api.GET("/broadcast", func(c *gin.Context) {
			text := c.Query("text")
			if text == "" {
				c.JSON(http.StatusBadRequest, gin.H{"error": "text 不能为空"})
				return
			}
			if err := hub.SendAll(mustJSON(chatMessage{Type: "broadcast", From: "server", Text: text})); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})
	}

	// 4. 把 gin.Engine 当作普通 http.Handler 交给 http.Server，便于优雅退出
	srv := &http.Server{Addr: *addr, Handler: r}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP 服务异常", "err", err)
			os.Exit(1)
		}
	}()
	slog.Info("Gin 示例已启动，浏览器访问即可作为客户端", "addr", *addr, "nodeID", hub.NodeID())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	_ = hub.Close(shutdownCtx)
	slog.Info("服务端已退出")
}

// authMiddleware 在 Gin 层完成鉴权，并把用户 ID 注入 request context 供 Hub 使用
func authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		userID := c.Query("user")
		if userID == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "缺少 user 参数"})
			return
		}
		if c.Query("token") != "demo" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "token 无效"})
			return
		}
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), userIDCtxKey{}, userID))
		c.Next()
	}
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
