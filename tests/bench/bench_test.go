// Package bench 是 wskit 的基准测试与容量测试集合（独立于 tests 下的功能测试）
//
// 文件划分：
//   - bench_test.go         单机模式的接收/发送类基准（原始文本、原始 JSON、路由、二进制）
//   - bench_scale_test.go   容量测试：最大连接数、每连接内存、并发与 handler 并发扩展性
//   - bench_redis_test.go   集群基准（真实 Redis，需设置 WSKIT_BENCH_REDIS_ADDR，否则自动 Skip）
//   - RESULTS.md            实测结果与参数
//
// 运行方式（在 tests/bench 目录下）：
//
//	go mod tidy
//	go test -run '^$' -bench . -benchtime=1x -count=3 -timeout 20m
//	go test -run 'TestParams|TestMemoryPerConnection|TestConcurrencyScaling|TestHandlerConcurrencyScaling' -v -timeout 20m
//	BENCH_MAX_CONNS=10000 go test -run TestMaxConnections -v -timeout 20m
//
// 注意：
//   - 跑基准时必须加 -run '^$'，否则容量测试（TestXxx）也会一起执行
//   - 本机时钟分辨率约 0.5ms，bench 内所有单轮负载都刻意做到 10ms 以上，
//     避免出现 elapsed=0、msg/s=+Inf
//   - 拆除顺序为先停服务端再关客户端，避免客户端进入 TIME_WAIT；
//     本机动态端口仅 16384 个，反复由客户端主动关闭会很快耗尽
//
// 说明：
//   - 客户端与服务端同进程运行，客户端同样使用 gorilla/websocket，
//     因此内存绝对值包含客户端开销，适合横向比较而非当作服务端上限
//   - 每个基准内部循环 b.N 轮，每轮固定处理 recvConns*recvMsgs 条消息，
//     自报 msg/s、ns/msg、B/msg、allocs/msg 四个指标
package bench

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

const (
	recvConns = 32   // 接收类基准的并发连接数
	recvMsgs  = 1000 // 每条连接每轮发送的消息数
	sendConns = 32   // 发送类基准的连接数

	// 本机时钟分辨率约 0.5ms（虚拟化环境），单轮耗时必须远大于该值，
	// 否则会出现 elapsed=0 导致 msg/s=+Inf。以下调用次数对应单轮 10~60ms
	sendCallsConn      = 4000 // SendConn 每轮调用次数（单发，每次只产生 1 条消息）
	sendCallsBroadcast = 200  // SendAll/SendUser/SendMultiConn 每轮调用次数（每次覆盖全部连接）

	bigQueue  = 8192 // 吞吐类用例的 handler 队列深度，避免突发触发慢消费者保护
	benchUser = "bench-user"
)

var (
	rawTextPayload = bytes.Repeat([]byte("a"), 64)
	rawJSONPayload = []byte(`{"a":"` + strings.Repeat("a", 64) + `"}`)
	routedPayload  = []byte(`{"route":"/bench","data":"` + strings.Repeat("a", 64) + `"}`)
	binaryPayload  = bytes.Repeat([]byte{0x01}, 64)
)

// waiter 用于等待一轮消息全部被处理完成
//
// 用带缓冲 channel 代替「原子计数 + 轮询 sleep」：Windows 下 time.Sleep 的
// 定时器粒度约 15.6ms，轮询会把低消息量场景的耗时放大一个数量级
type waiter struct{ ch chan struct{} }

func newWaiter(capHint int) *waiter { return &waiter{ch: make(chan struct{}, capHint)} }

func (w *waiter) hit() {
	select {
	case w.ch <- struct{}{}:
	default: // 容量已按单轮消息数预留，正常不会走到这里
	}
}

func (w *waiter) wait(tb testing.TB, n int) {
	tb.Helper()
	timeout := time.NewTimer(60 * time.Second)
	defer timeout.Stop()
	for i := 0; i < n; i++ {
		select {
		case <-w.ch:
		case <-timeout.C:
			tb.Fatalf("等待消息处理超时：%d/%d", i, n)
		}
	}
}

// serverConns 收集服务端 Conn 引用，用于发送类基准
type serverConns struct {
	mu   sync.Mutex
	list []*wskit.Conn
}

func (s *serverConns) hook(c *wskit.Conn, _ *http.Request) {
	s.mu.Lock()
	s.list = append(s.list, c)
	s.mu.Unlock()
}

func (s *serverConns) wait(tb testing.TB, n int, timeout time.Duration) []*wskit.Conn {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		s.mu.Lock()
		ln := len(s.list)
		s.mu.Unlock()
		if ln >= n {
			break
		}
		if time.Now().After(deadline) {
			tb.Fatalf("等待服务端连接超时：%d/%d", ln, n)
		}
		time.Sleep(time.Millisecond)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*wskit.Conn(nil), s.list...)
}

// teardown 先停服务端再关客户端：由服务端先发 FIN，客户端不进入 TIME_WAIT
//
// Windows 动态端口只有 16384 个，若每轮都由客户端主动关闭，反复跑用例会很快
// 耗尽临时端口并出现 connectex: Only one usage of each socket address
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
//
// BENCH_SEND_QUEUE 可覆盖 SendQueueSize，用于验证发送队列深度对突发的影响
// BENCH_HANDLER_QUEUE_BYTES 可覆盖 HandlerQueueBytes（支持 -1 禁用），用于对比字节上限开关对吞吐的影响
func startHub(tb testing.TB, cfg wskit.Config, hooks wskit.Hooks) (*wskit.Hub, string, func()) {
	tb.Helper()
	if v := envInt("BENCH_SEND_QUEUE", 0); v > 0 {
		cfg.SendQueueSize = v
	}
	if v := os.Getenv("BENCH_HANDLER_QUEUE_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			cfg.HandlerQueueBytes = n
		}
	}
	hub := wskit.NewWithConfig(cfg)
	hub.SetHooks(hooks)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	}))
	return hub, wsURL(srv.URL), func() {
		srv.Close()
		_ = hub.Close(tb.Context())
	}
}

func dialN(tb testing.TB, url string, n int) []*websocket.Conn {
	tb.Helper()
	d := newDialer()
	conns := make([]*websocket.Conn, 0, n)
	for i := range n {
		c, _, err := d.Dial(url, nil)
		if err != nil {
			tb.Fatalf("第 %d 条连接失败：%v", i, err)
		}
		conns = append(conns, c)
	}
	return conns
}

// dialNWithTabs 为多 tab 场景建立连接，每个连接带不同 tab 参数
func dialNWithTabs(tb testing.TB, url string, n int) []*websocket.Conn {
	tb.Helper()
	d := newDialer()
	conns := make([]*websocket.Conn, 0, n)
	for i := range n {
		c, _, err := d.Dial(url+"?tab="+strconv.Itoa(i), nil)
		if err != nil {
			tb.Fatalf("第 %d 条 tab 连接失败：%v", i, err)
		}
		conns = append(conns, c)
	}
	return conns
}

func closeAll(conns []*websocket.Conn) {
	for _, c := range conns {
		_ = c.Close()
	}
}

// startReaders 启动客户端读协程，每收到一条消息计入 waiter
func startReaders(clients []*websocket.Conn, w *waiter) {
	for _, c := range clients {
		go func(c *websocket.Conn) {
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
				w.hit()
			}
		}(c)
	}
}

// report 统一输出吞吐与分配指标
func report(b *testing.B, total int64, elapsed time.Duration, ms0, ms1 runtime.MemStats) {
	b.Helper()
	if total <= 0 || elapsed <= 0 {
		b.Fatalf("采样异常：total=%d elapsed=%v（单轮耗时需远大于时钟分辨率）", total, elapsed)
	}
	b.ReportMetric(float64(total)/elapsed.Seconds(), "msg/s")
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(total), "ns/msg")
	b.ReportMetric(float64(ms1.TotalAlloc-ms0.TotalAlloc)/float64(total), "B/msg")
	b.ReportMetric(float64(ms1.Mallocs-ms0.Mallocs)/float64(total), "allocs/msg")
}

// ---------------------------------------------------------------- 接收基准

func runRecv(b *testing.B, conns, msgs int, msgType int, payload []byte,
	mk func(*waiter) (*wskit.Hub, string, func())) {
	b.Helper()
	w := newWaiter(conns * msgs)
	_, url, stop := mk(w)
	defer stop()

	clients := dialN(b, url, conns)
	defer teardown(stop, clients)

	var ms0, ms1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms0)

	var total int64
	var elapsed time.Duration
	for i := 0; i < b.N; i++ {
		start := time.Now()
		var wg sync.WaitGroup
		wg.Add(conns)
		for _, c := range clients {
			go func(c *websocket.Conn) {
				defer wg.Done()
				for j := 0; j < msgs; j++ {
					if err := c.WriteMessage(msgType, payload); err != nil {
						return
					}
				}
			}(c)
		}
		wg.Wait()
		w.wait(b, conns*msgs)
		elapsed += time.Since(start)
		total += int64(conns * msgs)
	}

	runtime.ReadMemStats(&ms1)
	report(b, total, elapsed, ms0, ms1)
}

// BenchmarkRecvRawText 原始文本格式：OnMessage 直接收到字节
func BenchmarkRecvRawText(b *testing.B) {
	runRecv(b, recvConns, recvMsgs, websocket.TextMessage, rawTextPayload,
		func(w *waiter) (*wskit.Hub, string, func()) {
			return startHub(b, wskit.Config{HandlerQueueSize: bigQueue}, wskit.Hooks{
				OnMessage: func(*wskit.Conn, []byte) { w.hit() },
			})
		})
}

// BenchmarkRecvRawJSON 原始 JSON 格式（不含 route），用于观察信封识别成本
func BenchmarkRecvRawJSON(b *testing.B) {
	runRecv(b, recvConns, recvMsgs, websocket.TextMessage, rawJSONPayload,
		func(w *waiter) (*wskit.Hub, string, func()) {
			return startHub(b, wskit.Config{HandlerQueueSize: bigQueue}, wskit.Hooks{
				OnMessage: func(*wskit.Conn, []byte) { w.hit() },
			})
		})
}

// BenchmarkRecvRouted 路由格式：{"route":"/bench","data":...} 走路由器
func BenchmarkRecvRouted(b *testing.B) {
	runRecv(b, recvConns, recvMsgs, websocket.TextMessage, routedPayload,
		func(w *waiter) (*wskit.Hub, string, func()) {
			hub, url, stop := startHub(b, wskit.Config{HandlerQueueSize: bigQueue}, wskit.Hooks{})
			hub.Handle("/bench", func(*wskit.Context) { w.hit() })
			return hub, url, stop
		})
}

// BenchmarkRecvBinary 二进制格式：OnBinaryMessage 回调
func BenchmarkRecvBinary(b *testing.B) {
	runRecv(b, recvConns, recvMsgs, websocket.BinaryMessage, binaryPayload,
		func(w *waiter) (*wskit.Hub, string, func()) {
			return startHub(b, wskit.Config{HandlerQueueSize: bigQueue}, wskit.Hooks{
				OnBinaryMessage: func(*wskit.Conn, []byte) { w.hit() },
			})
		})
}

// BenchmarkRecvRoutedSlow 慢 handler（200µs），固定 4 个 worker 观察并发收益
//
// 库默认 HandlerConcurrency 已降为 2（面向万级连接的内存取舍），此处显式设置为 4，
// 保持该用例与历史数据可比
func BenchmarkRecvRoutedSlow(b *testing.B) {
	runRecv(b, 8, 200, websocket.TextMessage, routedPayload,
		func(w *waiter) (*wskit.Hub, string, func()) {
			hub, url, stop := startHub(b, wskit.Config{
				HandlerQueueSize:   bigQueue,
				HandlerConcurrency: 4,
			}, wskit.Hooks{})
			hub.Handle("/bench", func(*wskit.Context) {
				time.Sleep(200 * time.Microsecond)
				w.hit()
			})
			return hub, url, stop
		})
}

// ---------------------------------------------------------------- 发送基准

type sendKind int

const (
	sendConnKind sendKind = iota
	sendAllKind
	sendUserKind
	sendMultiKind
)

func runSend(b *testing.B, kind sendKind, conns int) {
	b.Helper()
	var set serverConns
	hub, url, stop := startHub(b, wskit.Config{HandlerQueueSize: bigQueue}, wskit.Hooks{OnConnect: set.hook})
	defer stop()

	if kind == sendUserKind {
		// 同一用户、多 tab：每个连接占用不同槽位，SendUser 才能覆盖全部连接
		hub.SetHooks(wskit.Hooks{OnConnAuthn: func(*http.Request) (string, error) {
			return benchUser, nil
		}})
		hub.SetClientType(func(*http.Request) string { return "bench" })
		hub.SetMultiTab("bench")
	}

	var clients []*websocket.Conn
	if kind == sendUserKind {
		clients = dialNWithTabs(b, url, conns)
	} else {
		clients = dialN(b, url, conns)
	}
	defer teardown(stop, clients)

	sconns := set.wait(b, conns, 10*time.Second)
	ids := make([]string, len(sconns))
	for i, c := range sconns {
		ids[i] = c.ConnID()
	}

	// 单轮调用次数与每次调用产生的消息数
	calls := sendCallsBroadcast
	fanout := len(ids)
	if kind == sendConnKind {
		calls, fanout = sendCallsConn, 1
	}
	w := newWaiter(calls * fanout)
	startReaders(clients, w)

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
		case sendConnKind:
			for j := 0; j < calls; j++ {
				if err := hub.SendConn(ids[j%len(ids)], msg); err != nil {
					b.Fatalf("SendConn: %v", err)
				}
				delivered++
			}
		case sendAllKind:
			for j := 0; j < calls; j++ {
				if err := hub.SendAll(msg); err != nil {
					b.Fatalf("SendAll: %v", err)
				}
				delivered += int64(len(ids))
			}
		case sendUserKind:
			for j := 0; j < calls; j++ {
				if err := hub.SendUser(benchUser, msg); err != nil {
					b.Fatalf("SendUser: %v", err)
				}
				delivered += int64(len(ids))
			}
		case sendMultiKind:
			for j := 0; j < calls; j++ {
				if err := hub.SendMultiConn(ids, msg); err != nil {
					b.Fatalf("SendMultiConn: %v", err)
				}
				delivered += int64(len(ids))
			}
		}
		w.wait(b, int(delivered))
		elapsed += time.Since(start)
		total += delivered
	}

	runtime.ReadMemStats(&ms1)
	report(b, total, elapsed, ms0, ms1)
}

// BenchmarkSendConn 服务端向单个连接发送
func BenchmarkSendConn(b *testing.B) { runSend(b, sendConnKind, sendConns) }

// BenchmarkSendAll 服务端向本机全部连接广播
func BenchmarkSendAll(b *testing.B) { runSend(b, sendAllKind, sendConns) }

// BenchmarkSendUserMultiTab 向同一用户的多 tab 连接群发送
func BenchmarkSendUserMultiTab(b *testing.B) { runSend(b, sendUserKind, sendConns) }

// BenchmarkSendMultiConn 向一组连接批量发送
func BenchmarkSendMultiConn(b *testing.B) { runSend(b, sendMultiKind, sendConns) }

// ---------------------------------------------------------------- 发送失败路径基准
//
// 下面两个基准专门覆盖批量发送的失败路径：向一批不在线的目标发送，全部返回
// ErrConnNotFound。改造前每个失败目标都会 append 一条 error 再 errors.Join，
// 内存随目标数线性增长；改造后用 errSummary 计数，内存恒定为 O(1)
// 与上方 BenchmarkSendMultiConn（成功路径）配合，可同时观察正常与异常两种形态

// runSendOffline 向 n 个离线目标执行 SendMultiConn
func runSendOffline(b *testing.B, n int) {
	hub := wskit.New()
	defer func() { _ = hub.Close(context.Background()) }()

	ids := make([]string, n)
	for i := range ids {
		ids[i] = "offline-" + strconv.Itoa(i)
	}
	msg := wskit.Text("hello")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := hub.SendMultiConn(ids, msg); err == nil {
			b.Fatal("离线目标应返回错误")
		}
	}
}

// BenchmarkSendMultiConnOffline1k 向 1000 个离线目标批量发送（失败路径）
func BenchmarkSendMultiConnOffline1k(b *testing.B) { runSendOffline(b, 1000) }

// BenchmarkSendMultiConnOffline10k 向 10000 个离线目标批量发送（失败路径）
func BenchmarkSendMultiConnOffline10k(b *testing.B) { runSendOffline(b, 10000) }

// ---------------------------------------------------------------- 建连与连接级 API

// BenchmarkUpgrade 连接建立吞吐（含握手、注册、启动读写协程）
func BenchmarkUpgrade(b *testing.B) {
	b.ReportAllocs()
	hub, url, stop := startHub(b, wskit.Config{}, wskit.Hooks{})
	defer stop()

	d := newDialer()
	const perRound = 100
	var total int64
	var elapsed time.Duration
	for b.Loop() {
		conns := make([]*websocket.Conn, 0, perRound)
		start := time.Now()
		for j := 0; j < perRound; j++ {
			c, _, err := d.Dial(url, nil)
			if err != nil {
				b.Fatalf("第 %d 条连接失败：%v", j, err)
			}
			conns = append(conns, c)
		}
		elapsed += time.Since(start)
		total += perRound

		closeAll(conns)
		for hub.Count() > 0 {
			time.Sleep(time.Millisecond)
		}
	}
	b.ReportMetric(float64(total)/elapsed.Seconds(), "conn/s")
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(total), "ns/conn")
}

// BenchmarkConnKV 连接级自定义数据读写
func BenchmarkConnKV(b *testing.B) {
	b.ReportAllocs()
	var set serverConns
	_, url, stop := startHub(b, wskit.Config{}, wskit.Hooks{OnConnect: set.hook})
	defer stop()

	clients := dialN(b, url, 1)
	defer teardown(stop, clients)
	cs := set.wait(b, 1, 5*time.Second)
	c := cs[0]

	for i := 0; b.Loop(); i++ {
		c.Set("k", i)
		if v, ok := c.Get("k"); !ok || v.(int) != i {
			b.Fatalf("连接级数据读写不一致")
		}
	}
	b.StopTimer()
}
