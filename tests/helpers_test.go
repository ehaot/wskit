package tests

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

// 本文件是功能测试使用的公共 helper
//
// 基准测试在 tests/bench 包内；集群相关测试统一使用真实 Redis（redisx），
// 未配置 WSKIT_BENCH_REDIS_ADDR 时自动 Skip

// teardown 先停服务端再关客户端：由服务端先发 FIN，客户端不进入 TIME_WAIT
func teardown(stop func(), clients []*websocket.Conn) {
	stop()
	closeAll(clients)
}

func wsURL(httpURL string) string { return "ws" + strings.TrimPrefix(httpURL, "http") }

func newDialer() *websocket.Dialer {
	return &websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
		ReadBufferSize:   1024,
		WriteBufferSize:  1024,
	}
}

// startHub 启动一个 wskit Hub 的 httptest 服务
func startHub(tb testing.TB, cfg wskit.Config, hooks wskit.Hooks) (*wskit.Hub, string, func()) {
	tb.Helper()
	hub := wskit.NewWithConfig(cfg)
	hub.SetHooks(hooks)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	}))
	return hub, wsURL(srv.URL), func() {
		srv.Close()
		_ = hub.Close(context.Background())
	}
}

func closeAll(conns []*websocket.Conn) {
	for _, c := range conns {
		_ = c.Close()
	}
}

// newTestRedis 连接测试用 Redis，并返回本次用例独立的 key 前缀
//
// 用例结束时会按前缀清理写入的 key；未配置或连不上时直接 Skip
func newTestRedis(t *testing.T) (redis.UniversalClient, string) {
	t.Helper()
	addr := os.Getenv("WSKIT_BENCH_REDIS_ADDR")
	if addr == "" {
		t.Skip("未设置 WSKIT_BENCH_REDIS_ADDR，跳过需要 Redis 的集群测试")
	}
	cli := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: os.Getenv("WSKIT_BENCH_REDIS_PASSWORD"),
		PoolSize: 20,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cli.Ping(ctx).Err(); err != nil {
		_ = cli.Close()
		t.Skipf("Redis 不可用(%s)：%v", addr, err)
	}

	prefix := fmt.Sprintf("wskit:test:%s:%d", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() {
		cleanupRedisPrefix(cli, prefix)
		_ = cli.Close()
	})
	return cli, prefix
}

// cleanupRedisPrefix 按前缀清理本次测试写入的 key
func cleanupRedisPrefix(cli redis.UniversalClient, prefix string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	iter := cli.Scan(ctx, 0, prefix+"*", 500).Iterator()
	keys := make([]string, 0, 500)
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
		if len(keys) == cap(keys) {
			_ = cli.Del(ctx, keys...).Err()
			keys = keys[:0]
		}
	}
	if len(keys) > 0 {
		_ = cli.Del(ctx, keys...).Err()
	}
}
