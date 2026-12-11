// 集群模式示例
//
// 多个节点通过 Redis 共享连接位置信息并转发消息，网关层可水平扩容
// 启动前置条件：可用的 Redis（默认 127.0.0.1:6379）
//
// 启动两个节点（节点 ID 必须唯一，监听地址不能冲突）：
//
//	go run ./cluster -node node-1 -addr :8081
//	go run ./cluster -node node-2 -addr :8082
//
// 然后分别用浏览器打开 http://127.0.0.1:8081 和 http://127.0.0.1:8082，
// 用不同用户 ID 连接，即可验证跨节点广播与私聊
// 同一用户也可以用不同的客户端类型（web/app）同时在线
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
	"github.com/ehaot/wskit/redisx"
	"github.com/redis/go-redis/v9"
)

// indexHTML 浏览器端页面，随二进制一起编译
//
//go:embed index.html
var indexHTML []byte

// chatMessage 服务端下发给客户端的消息体
type chatMessage struct {
	Type     string `json:"type,omitempty"`
	From     string `json:"from,omitempty"`
	To       string `json:"to,omitempty"`
	NodeID   string `json:"nodeId,omitempty"`
	ConnID   string `json:"connId,omitempty"`
	Client   string `json:"client,omitempty"`
	Text     string `json:"text,omitempty"`
	Error    string `json:"error,omitempty"`
	Connects int64  `json:"connects,omitempty"`
}

func main() {
	addr := flag.String("addr", ":8081", "HTTP 监听地址")
	nodeID := flag.String("node", "node-1", "集群节点 ID，每个节点必须唯一")
	redisAddr := flag.String("redis", "127.0.0.1:6379", "Redis 地址")
	redisPassword := flag.String("redis-password", "", "Redis 密码")
	redisDB := flag.Int("redis-db", 0, "Redis DB")
	prefix := flag.String("prefix", "wskit-demo", "Redis key / channel 前缀")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	// 1. 创建 Redis 客户端（读写超时、连接池等参数由业务方按需配置）
	rdb := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:    []string{*redisAddr},
		Password: *redisPassword,
		DB:       *redisDB,
	})
	defer rdb.Close()

	pingCtx, pingCancel := context.WithTimeout(context.Background(), 5*time.Second)
	err := rdb.Ping(pingCtx).Err()
	pingCancel()
	if err != nil {
		slog.Error("Redis 连接失败", "addr", *redisAddr, "err", err)
		os.Exit(1)
	}

	// 2. 基于同一个 Redis 客户端创建注册表与转发器
	provider := redisx.NewProvider(rdb,
		redisx.WithKeyPrefix(*prefix),
		redisx.WithConnTTL(90*time.Second), // 必须大于 Hub 的 PingPeriod
	)

	hub := wskit.NewWithConfig(wskit.Config{
		PingPeriod:   20 * time.Second,
		ReadDeadline: 60 * time.Second,
	})
	hub.SetLogger(logger)

	// 按 query 参数 client 区分客户端类型，同一用户可同时在线多个端（web/app/...）
	hub.SetClientType(func(r *http.Request) string {
		return r.URL.Query().Get("client")
	})

	// 3. 注入集群能力：先设置唯一节点 ID，再注册注册表与转发器
	if err := hub.SetNodeID(*nodeID); err != nil {
		slog.Error("设置节点 ID 失败", "nodeID", *nodeID, "err", err)
		os.Exit(1)
	}
	hub.SetRegistry(provider.Registry)
	if err := hub.SetForwarder(provider.Forwarder); err != nil { // 内部会订阅本节点的转发频道
		slog.Error("订阅转发器失败", "nodeID", *nodeID, "err", err)
		os.Exit(1)
	}

	hub.SetHooks(wskit.Hooks{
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
			slog.Info("连接建立", "connID", c.ConnID(), "userID", c.UserID(),
				"clientType", c.ClientType(), "node", hub.NodeID())
			sendJSON(c, chatMessage{Type: "welcome", From: "server", NodeID: hub.NodeID(), ConnID: c.ConnID()})
		},
		OnClose: func(c *wskit.Conn) {
			slog.Info("连接关闭", "connID", c.ConnID(), "userID", c.UserID(), "node", hub.NodeID())
		},
		// 不含 route 字段的普通文本帧，原样回显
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

	// 集群广播：本机直接投递，其余节点通过 Forwarder 转发
	hub.Handle("/chat/send", func(ctx *wskit.Context) {
		var in struct {
			Text string `json:"text"`
		}
		if err := ctx.Bind(&in); err != nil || in.Text == "" {
			sendJSON(ctx.Conn, chatMessage{Type: "error", Error: "text 不能为空"})
			return
		}
		_ = hub.SendAll(mustJSON(chatMessage{
			Type: "chat", From: ctx.UserID(), Client: ctx.ClientType(),
			NodeID: hub.NodeID(), ConnID: ctx.ConnID(), Text: in.Text,
		}))
	})

	// 私聊：目标连接可能在本机，也可能在其它节点
	hub.Handle("/chat/private", func(ctx *wskit.Context) {
		var in struct {
			To   string `json:"to"`
			Text string `json:"text"`
		}
		if err := ctx.Bind(&in); err != nil || in.To == "" || in.Text == "" {
			sendJSON(ctx.Conn, chatMessage{Type: "error", Error: "to/text 不能为空"})
			return
		}
		if err := hub.SendUser(in.To, mustJSON(chatMessage{
			Type: "private", From: ctx.UserID(), Client: ctx.ClientType(),
			To: in.To, NodeID: hub.NodeID(), Text: in.Text,
		})); err != nil {
			sendJSON(ctx.Conn, chatMessage{Type: "error", Error: "发送失败: " + err.Error()})
			return
		}
		sendJSON(ctx.Conn, chatMessage{Type: "ok", To: in.To, Text: in.Text})
	})

	// 查询自身连接信息
	hub.Handle("/chat/me", func(ctx *wskit.Context) {
		sendJSON(ctx.Conn, chatMessage{
			Type:     "me",
			From:     ctx.UserID(),
			Client:   ctx.ClientType(),
			ConnID:   ctx.ConnID(),
			NodeID:   hub.NodeID(),
			Connects: hub.Count(),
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

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		if err := hub.Upgrade(w, r); err != nil {
			slog.Warn("升级连接失败", "err", err)
		}
	})

	// 向指定用户推送：无论用户连在哪个节点都能送达
	mux.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		userID := r.URL.Query().Get("user")
		text := r.URL.Query().Get("text")
		if userID == "" || text == "" {
			http.Error(w, "user/text 不能为空", http.StatusBadRequest)
			return
		}
		if err := hub.SendUser(userID, mustJSON(chatMessage{
			Type: "push", From: "server", To: userID, NodeID: hub.NodeID(), Text: text,
		})); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})

	// 全集群广播
	mux.HandleFunc("/api/broadcast", func(w http.ResponseWriter, r *http.Request) {
		text := r.URL.Query().Get("text")
		if text == "" {
			http.Error(w, "text 不能为空", http.StatusBadRequest)
			return
		}
		if err := hub.SendAll(mustJSON(chatMessage{
			Type: "broadcast", From: "server", NodeID: hub.NodeID(), Text: text,
		})); err != nil {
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
	slog.Info("集群示例已启动，浏览器访问即可作为客户端",
		"addr", *addr, "nodeID", hub.NodeID(), "redis", *redisAddr)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	// 先停止接收新连接，再等待存量连接拆除、注册信息注销、转发器关闭
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	_ = hub.Close(shutdownCtx)
	slog.Info("节点已退出", "nodeID", hub.NodeID())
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
