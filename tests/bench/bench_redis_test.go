package bench

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/ehaot/wskit/redisx"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

// 本文件是「真实 Redis」版集群基准，与 bench_cluster_test.go 的内存模拟版对照使用：
//   - 内存版：测框架自身的注册表查找 / 转发编解码 / 本地投递开销（下限）
//   - Redis 版：叠加 go-redis 序列化、网络 RTT、Pub/Sub 投递（真实成本）
//
// 需要一个可用的单机 Redis（当前实现不支持 Redis Cluster，Lua 会跨槽）：
//
//	WSKIT_BENCH_REDIS_ADDR=127.0.0.1:6379 go test -run '^$' -bench 'Redis' ./bench -benchtime=1x
//
// 未设置该环境变量时全部用例自动 Skip，不影响默认基准

// newBenchRedis 连接 Redis 并准备独立 key 前缀；结束时清理本次产生的所有 key
func newBenchRedis(tb testing.TB, name string) (redis.UniversalClient, string) {
	tb.Helper()
	cli := redis.NewClient(&redis.Options{
		Addr:     "127.0.0.1:6379",
		Password: "reids123.",
		PoolSize: 100, // 默认 10 会先把连接池排队算进耗时
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cli.Ping(ctx).Err(); err != nil {
		_ = cli.Close()
		tb.Skipf("Redis 不可用(%s)：%v", "127.0.0.1:6379", err)
	}

	prefix := fmt.Sprintf("wskit:bench:%s:%d", name, time.Now().UnixNano())
	tb.Cleanup(func() {
		cleanupRedisPrefix(cli, prefix)
		_ = cli.Close()
	})
	return cli, prefix
}

// cleanupRedisPrefix 按前缀清理本次基准写入的 key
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

// ---------------------------------------------------------------- 集群基准

// startClusterHub 启动集群模式下的一个节点
func startClusterHub(tb testing.TB, nodeID string, reg wskit.IConnRegistry, fwd wskit.IForwarder, hooks wskit.Hooks) (*wskit.Hub, string, func()) {
	tb.Helper()
	hub := wskit.NewWithConfig(wskit.Config{HandlerQueueSize: bigQueue})
	if err := hub.SetNodeID(nodeID); err != nil {
		tb.Fatalf("SetNodeID(%q): %v", nodeID, err)
	}
	hub.SetHooks(hooks)
	hub.SetRegistry(reg)
	if err := hub.SetForwarder(fwd); err != nil {
		tb.Fatalf("SetForwarder: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	}))
	return hub, wsURL(srv.URL), func() {
		srv.Close()
		_ = hub.Close(context.Background())
	}
}

type redisSendKind int

const (
	redisSendConn redisSendKind = iota // 跨节点单发
	redisSendUser                      // 按用户（本机 + 远端）
	redisSendAll                       // 全局广播
)

func runRedisClusterSend(b *testing.B, kind redisSendKind) {
	b.Helper()
	cli, prefix := newBenchRedis(b, b.Name())
	opt := redisx.WithKeyPrefix(prefix)
	pA := redisx.NewProvider(cli, opt)
	pB := redisx.NewProvider(cli, opt)

	auth := func(*http.Request) (string, error) { return benchUser, nil }
	clientType := func(r *http.Request) string { return r.URL.Query().Get("client") }
	var setA, setB serverConns
	hubA, urlA, stopA := startClusterHub(b, "redis-A", pA.Registry, pA.Forwarder,
		wskit.Hooks{OnConnAuthn: auth, OnConnect: setA.hook})
	defer stopA()
	hubB, urlB, stopB := startClusterHub(b, "redis-B", pB.Registry, pB.Forwarder,
		wskit.Hooks{OnConnAuthn: auth, OnConnect: setB.hook})
	defer stopB()

	// 两个节点上的连接都属于同一用户、同一客户端类型，用不同 tab 避免同槽位互相顶替
	hubA.SetClientType(clientType)
	hubB.SetClientType(clientType)
	hubA.SetMultiTab("web")
	hubB.SetMultiTab("web")

	const perNode = 16
	clientsA := dialClusterTabs(b, urlA, "a", perNode)
	clientsB := dialClusterTabs(b, urlB, "b", perNode)
	defer func() {
		// 先由服务端关闭，客户端不进入 TIME_WAIT
		stopA()
		stopB()
		closeAll(clientsA)
		closeAll(clientsB)
	}()

	setA.wait(b, perNode, 10*time.Second)
	cb := setB.wait(b, perNode, 10*time.Second)
	ids := make([]string, len(cb))
	for i, c := range cb {
		ids[i] = c.ConnID()
	}

	// 确认注册表在 Redis 中可见，避免把"没注册成功"误测成"发送很快"
	ctx := context.Background()
	if _, ok, err := pA.Registry.LookupByConnID(ctx, ids[0]); err != nil || !ok {
		b.Fatalf("Redis 注册表不可见：ok=%v err=%v", ok, err)
	}

	calls, fanout := sendCallsBroadcast, perNode*2
	if kind == redisSendConn {
		calls, fanout = sendCallsConn, 1
	}
	w := newWaiter(calls * fanout)
	startReaders(clientsA, w)
	startReaders(clientsB, w)

	msg := wskit.Text("hello")

	var ms0, ms1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms0)

	var total int64
	var elapsed time.Duration
	for i := 0; i < b.N; i++ {
		start := time.Now()
		var delivered int64
		switch kind {
		case redisSendConn:
			for j := 0; j < calls; j++ {
				if err := hubA.SendConn(ids[j%len(ids)], msg); err != nil {
					b.Fatalf("Redis 集群 SendConn: %v", err)
				}
				delivered++
			}
		case redisSendUser:
			for j := 0; j < calls; j++ {
				if err := hubA.SendUser(benchUser, msg); err != nil {
					b.Fatalf("Redis 集群 SendUser: %v", err)
				}
				delivered += int64(perNode * 2)
			}
		case redisSendAll:
			for j := 0; j < calls; j++ {
				if err := hubA.SendAll(msg); err != nil {
					b.Fatalf("Redis 集群 SendAll: %v", err)
				}
				delivered += int64(perNode * 2)
			}
		}
		w.wait(b, int(delivered))
		elapsed += time.Since(start)
		total += delivered
	}

	runtime.ReadMemStats(&ms1)
	report(b, total, elapsed, ms0, ms1)
}

// BenchmarkRedisClusterSendConn 跨节点单发（含注册表 LookupByConnID + PUBLISH）
func BenchmarkRedisClusterSendConn(b *testing.B) { runRedisClusterSend(b, redisSendConn) }

// BenchmarkRedisClusterSendUser 按用户发送（本机直发 + 远端节点转发）
func BenchmarkRedisClusterSendUser(b *testing.B) { runRedisClusterSend(b, redisSendUser) }

// BenchmarkRedisClusterSendAll 全局广播（本机广播 + 全局频道）
func BenchmarkRedisClusterSendAll(b *testing.B) { runRedisClusterSend(b, redisSendAll) }

// dialClusterTabs 建立同一用户、同一客户端类型、不同 tab 的连接
//
// 若不分 tab，同用户同端会落到同一槽位并互相顶替，基准测到的将是连接抖动而非发送能力
func dialClusterTabs(tb testing.TB, url, nodeTag string, n int) []*websocket.Conn {
	tb.Helper()
	d := newDialer()
	conns := make([]*websocket.Conn, 0, n)
	for i := 0; i < n; i++ {
		c, _, err := d.Dial(fmt.Sprintf("%s?client=web&tab=%s-%d", url, nodeTag, i), nil)
		if err != nil {
			tb.Fatalf("第 %d 条集群连接失败：%v", i, err)
		}
		conns = append(conns, c)
	}
	return conns
}

// ---------------------------------------------------------------- 注册表微基准

// BenchmarkRedisRegistryRegisterUnregister 测量一次注册 + 注销的完整开销
func BenchmarkRedisRegistryRegisterUnregister(b *testing.B) {
	cli, prefix := newBenchRedis(b, b.Name())
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))
	ctx := context.Background()
	meta := wskit.ConnMeta{UserID: benchUser, ClientType: "web", NodeID: "redis-bench"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		meta.ConnID = fmt.Sprintf("conn-%d", i)
		if _, err := reg.Register(ctx, meta); err != nil {
			b.Fatalf("Register: %v", err)
		}
		if err := reg.Unregister(ctx, meta.ConnID); err != nil {
			b.Fatalf("Unregister: %v", err)
		}
	}
}

// BenchmarkRedisRegistryLookupByConnID 测量跨节点单发前的连接定位开销
func BenchmarkRedisRegistryLookupByConnID(b *testing.B) {
	cli, prefix := newBenchRedis(b, b.Name())
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))
	ctx := context.Background()
	meta := wskit.ConnMeta{ConnID: "lookup-conn", UserID: benchUser, ClientType: "web", NodeID: "redis-bench"}
	if _, err := reg.Register(ctx, meta); err != nil {
		b.Fatalf("Register: %v", err)
	}
	defer func() { _ = reg.Unregister(ctx, meta.ConnID) }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, err := reg.LookupByConnID(ctx, meta.ConnID); err != nil || !ok {
			b.Fatalf("LookupByConnID: ok=%v err=%v", ok, err)
		}
	}
}

// BenchmarkRedisRegistryLookupByUser 测量按用户发送前的连接定位开销（8 个端点）
func BenchmarkRedisRegistryLookupByUser(b *testing.B) {
	cli, prefix := newBenchRedis(b, b.Name())
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))
	ctx := context.Background()

	const tabs = 8
	metas := make([]wskit.ConnMeta, 0, tabs)
	for i := 0; i < tabs; i++ {
		m := wskit.ConnMeta{
			ConnID:     fmt.Sprintf("lookup-user-%d", i),
			UserID:     benchUser,
			ClientType: "web",
			TabID:      fmt.Sprintf("tab-%d", i),
			NodeID:     "redis-bench",
		}
		if _, err := reg.Register(ctx, m); err != nil {
			b.Fatalf("Register: %v", err)
		}
		metas = append(metas, m)
	}
	defer func() {
		for _, m := range metas {
			_ = reg.Unregister(ctx, m.ConnID)
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := reg.LookupByUser(ctx, benchUser)
		if err != nil || len(got) != tabs {
			b.Fatalf("LookupByUser: len=%d err=%v", len(got), err)
		}
	}
}

// BenchmarkRedisRegistryRenew 测量每次心跳续期的开销
func BenchmarkRedisRegistryRenew(b *testing.B) {
	cli, prefix := newBenchRedis(b, b.Name())
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))
	ctx := context.Background()
	meta := wskit.ConnMeta{ConnID: "renew-conn", UserID: benchUser, ClientType: "web", NodeID: "redis-bench"}
	if _, err := reg.Register(ctx, meta); err != nil {
		b.Fatalf("Register: %v", err)
	}
	defer func() { _ = reg.Unregister(ctx, meta.ConnID) }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if ok, err := reg.Renew(ctx, meta); err != nil || !ok {
			b.Fatalf("Renew: ok=%v err=%v", ok, err)
		}
	}
}

// ---------------------------------------------------------------- takeConn 改造对照
//
// Register 的顶替路径原本是 LookupByConnID + Del 两次顺序往返，
// 现在合并为 take_conn.lua 一个脚本。下面在真实 Redis 上对比两种“取走旧连接元数据”的写法，
// 并给出完整 Register 顶替路径的端到端开销
//
// 运行方式（本机 Docker Redis）：
//
//	go test -run '^$' -bench 'RedisRegistry(Take|RegisterEvict)' ./bench -benchtime=1000x -count=10 -benchmem

// benchWriteOldConn 写入一条“被顶替”的连接元数据，作为不计时的准备步骤
//
// 字段布局与 RedisRegistry.Register 保持一致：connID 由 key 名承载，slot 由 clientType/tabId 派生
func benchWriteOldConn(ctx context.Context, cli redis.UniversalClient, key string, m wskit.ConnMeta) error {
	return cli.HSet(ctx, key,
		"userId", m.UserID,
		"clientType", m.ClientType,
		"tabId", m.TabID,
		"nodeId", m.NodeID,
	).Err()
}

// loadTakeConnScript 读取库内真实脚本，保证基准跑的就是线上同一份 Lua
func loadTakeConnScript(b *testing.B) *redis.Script {
	b.Helper()
	src, err := os.ReadFile(filepath.Join("..", "..", "redisx", "scripts", "take_conn.lua"))
	if err != nil {
		b.Fatalf("读取 take_conn.lua：%v", err)
	}
	return redis.NewScript(string(src))
}

// BenchmarkRedisRegistryTakeLegacy 测量改造前实现：HGETALL + DEL，两次顺序 RTT
func BenchmarkRedisRegistryTakeLegacy(b *testing.B) {
	cli, prefix := newBenchRedis(b, b.Name())
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))
	ctx := context.Background()
	ck := func(id string) string { return prefix + ":conn:" + id }

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		id := fmt.Sprintf("old-%d", i)
		m := wskit.ConnMeta{ConnID: id, UserID: benchUser, ClientType: "web", NodeID: "bench-node"}
		if err := benchWriteOldConn(ctx, cli, ck(id), m); err != nil {
			b.Fatalf("准备旧连接：%v", err)
		}
		b.StartTimer()

		if _, _, err := reg.LookupByConnID(ctx, id); err != nil {
			b.Fatalf("LookupByConnID: %v", err)
		}
		if err := cli.Del(ctx, ck(id)).Err(); err != nil {
			b.Fatalf("Del: %v", err)
		}
	}
}

// BenchmarkRedisRegistryTakeLua 测量改造后实现：take_conn.lua 一次 RTT，含 Go 侧字段解析
func BenchmarkRedisRegistryTakeLua(b *testing.B) {
	cli, prefix := newBenchRedis(b, b.Name())
	script := loadTakeConnScript(b)
	ctx := context.Background()
	ck := func(id string) string { return prefix + ":conn:" + id }

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		id := fmt.Sprintf("old-%d", i)
		m := wskit.ConnMeta{ConnID: id, UserID: benchUser, ClientType: "web", NodeID: "bench-node"}
		if err := benchWriteOldConn(ctx, cli, ck(id), m); err != nil {
			b.Fatalf("准备旧连接：%v", err)
		}
		b.StartTimer()

		vals, err := script.Run(ctx, cli, []string{ck(id)}).Slice()
		if err != nil {
			b.Fatalf("take_conn: %v", err)
		}
		if len(vals) == 0 {
			b.Fatal("take_conn 未取到旧连接")
		}
		// 与 RedisRegistry.takeConn 相同的字段解析，保证计时包含 Go 侧开销
		got := wskit.ConnMeta{ConnID: id}
		for j := 0; j+1 < len(vals); j += 2 {
			field, _ := vals[j].(string)
			value := vals[j+1].(string)
			switch field {
			case "userId":
				got.UserID = value
			case "clientType":
				got.ClientType = value
			case "tabId":
				got.TabID = value
			case "nodeId":
				got.NodeID = value
			}
		}
		_ = got
	}
}

// BenchmarkRedisRegistryRegisterEvict 测量完整顶替路径（当前实现）的端到端开销
//
// 每轮使用独立用户，避免上一轮的连接干扰下一轮；准备旧连接的部分不计时
func BenchmarkRedisRegistryRegisterEvict(b *testing.B) {
	cli, prefix := newBenchRedis(b, b.Name())
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		uid := fmt.Sprintf("evict-user-%d", i)
		old := wskit.ConnMeta{
			ConnID: fmt.Sprintf("old-%d", i), UserID: uid, ClientType: "web", NodeID: "node-a",
		}

		b.StopTimer()
		if _, err := reg.Register(ctx, old); err != nil {
			b.Fatalf("准备旧连接：%v", err)
		}
		b.StartTimer()

		nw := wskit.ConnMeta{
			ConnID: fmt.Sprintf("new-%d", i), UserID: uid, ClientType: "web", NodeID: "node-b",
		}
		ev, err := reg.Register(ctx, nw)
		if err != nil {
			b.Fatalf("Register: %v", err)
		}
		if ev == nil || ev.ConnID != old.ConnID || ev.NodeID != old.NodeID {
			b.Fatalf("未取到被顶替连接：%+v", ev)
		}
	}
}
