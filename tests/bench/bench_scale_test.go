package bench

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// envInt 读取可覆盖的测试规模参数。
func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

// TestParams 输出本次测试的必需环境参数。
func TestParams(t *testing.T) {
	t.Logf("go=%s os=%s arch=%s cpu=%d gomaxprocs=%d",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.GOMAXPROCS(0))
	t.Logf("默认规模：recvConns=%d recvMsgs=%d sendConns=%d sendCallsConn=%d sendCallsBroadcast=%d bigQueue=%d",
		recvConns, recvMsgs, sendConns, sendCallsConn, sendCallsBroadcast, bigQueue)
	t.Logf("可用环境变量：BENCH_MAX_CONNS=%d BENCH_MEM_CONNS=%d BENCH_HANDLER_CONC=%d BENCH_SEND_QUEUE=%d",
		envInt("BENCH_MAX_CONNS", 5000), envInt("BENCH_MEM_CONNS", 1000),
		envInt("BENCH_HANDLER_CONC", 4), envInt("BENCH_SEND_QUEUE", 256))
}

// ---------------------------------------------------------------- 每连接内存

func startBare(tb testing.TB) (string, func()) {
	tb.Helper()
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
			}
		}()
	}))
	return wsURL(srv.URL), srv.Close
}

func measureMemory(t *testing.T, n int, start func() (string, func())) {
	t.Helper()
	url, stop := start()
	defer stop()

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	g0 := runtime.NumGoroutine()

	d := newDialer()
	conns := make([]*websocket.Conn, 0, n)
	for i := 0; i < n; i++ {
		c, _, err := d.Dial(url, nil)
		if err != nil {
			t.Fatalf("第 %d 条连接失败：%v", i, err)
		}
		conns = append(conns, c)
	}
	defer func() {
		stop() // 服务端先关，避免客户端 TIME_WAIT 耗尽临时端口
		closeAll(conns)
	}()

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	g1 := runtime.NumGoroutine()

	// MemStats 字段是无符号的，GC 后可能变小，先转成有符号再算差值
	heapKB := float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / 1024
	stackKB := float64(int64(after.StackInuse)-int64(before.StackInuse)) / 1024
	sysKB := float64(int64(after.Sys)-int64(before.Sys)) / 1024
	t.Logf("%d 连接：HeapAlloc +%.1f KB（%.2f KB/连接），StackInuse +%.1f KB（%.2f KB/连接），Sys +%.1f KB，协程 +%d（%.2f/连接）",
		n, heapKB, heapKB/float64(n), stackKB, stackKB/float64(n), sysKB, g1-g0, float64(g1-g0)/float64(n))
}

// TestMemoryPerConnection 测量不同配置下的每连接内存与协程开销。
func TestMemoryPerConnection(t *testing.T) {
	n := envInt("BENCH_MEM_CONNS", 1000)
	cases := []struct {
		name  string
		start func() (string, func())
	}{
		{"bare", func() (string, func()) { return startBare(t) }},
		{"wskit-default", func() (string, func()) {
			_, url, stop := startHub(t, wskit.Config{}, wskit.Hooks{})
			return url, stop
		}},
		{"wskit-conc1", func() (string, func()) {
			_, url, stop := startHub(t, wskit.Config{
				HandlerConcurrency: 1,
			}, wskit.Hooks{})
			return url, stop
		}},
		{"wskit-conc4", func() (string, func()) {
			_, url, stop := startHub(t, wskit.Config{
				HandlerConcurrency: 4,
			}, wskit.Hooks{})
			return url, stop
		}},
		{"wskit-lowqueue", func() (string, func()) {
			_, url, stop := startHub(t, wskit.Config{
				SendQueueSize:      32,
				HandlerQueueSize:   16,
				HandlerConcurrency: 1,
			}, wskit.Hooks{})
			return url, stop
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			measureMemory(t, n, tc.start)
		})
	}
}

// ---------------------------------------------------------------- 最大连接数

// TestMaxConnections 持续建连直到失败或达到上限，报告可承载的连接数与内存。
//
// 上限由 BENCH_MAX_CONNS 控制，默认 5000；结果同时受 OS 句柄与客户端临时端口限制。
func TestMaxConnections(t *testing.T) {
	limit := envInt("BENCH_MAX_CONNS", 5000)
	var set serverConns
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 30 * time.Minute},
		wskit.Hooks{OnConnect: set.hook})
	defer stop()

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	g0 := runtime.NumGoroutine()

	d := newDialer()
	conns := make([]*websocket.Conn, 0, limit)
	start := time.Now()
	var firstErr error
	for i := 0; i < limit; i++ {
		c, _, err := d.Dial(url, nil)
		if err != nil {
			firstErr = err
			break
		}
		conns = append(conns, c)
		if (i+1)%1000 == 0 {
			t.Logf("已建立 %d 条连接，耗时 %s", i+1, time.Since(start))
		}
	}
	elapsed := time.Since(start)

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	g1 := runtime.NumGoroutine()

	heapMB := float64(after.HeapAlloc-before.HeapAlloc) / (1 << 20)
	heapKBPer := float64(after.HeapAlloc-before.HeapAlloc) / 1024 / float64(len(conns))
	t.Logf("结果：成功 %d 条（测试上限 %d，失败原因=%v）", len(conns), limit, firstErr)
	t.Logf("建连：总耗时 %s，速率 %.0f 连接/s", elapsed, float64(len(conns))/elapsed.Seconds())
	t.Logf("内存：HeapAlloc +%.1f MB（%.2f KB/连接），协程 +%d（%.2f/连接）",
		heapMB, heapKBPer, g1-g0, float64(g1-g0)/float64(len(conns)))

	// 分批由服务端主动关闭：一次性拆除上万条连接会让大量协程同时就绪，
	// 触发 Go runtime 的 10000 线程上限（thread exhaustion）。
	sconns := set.wait(t, len(conns), 30*time.Second)
	for i := 0; i < len(sconns); i += 500 {
		end := min(i+500, len(sconns))
		for _, c := range sconns[i:end] {
			_ = hub.Remove(c.ConnID())
		}
		time.Sleep(20 * time.Millisecond)
	}
	for hub.Count() > 0 {
		time.Sleep(10 * time.Millisecond)
	}
	closeAll(conns)
}

// ---------------------------------------------------------------- 并发扩展性

// TestConcurrencyScaling 固定每条连接的消息数，观察吞吐随连接数的变化。
func TestConcurrencyScaling(t *testing.T) {
	const (
		msgs  = 1000
		queue = 2048
	)
	conc := min(envInt("BENCH_HANDLER_CONC", 4), 64)
	t.Logf("HandlerConcurrency=%d", conc)
	for _, conns := range []int{1, 4, 16, 64, 256} {
		t.Run(fmt.Sprintf("conns=%d", conns), func(t *testing.T) {
			w := newWaiter(conns * msgs)
			_, url, stop := startHub(t, wskit.Config{
				HandlerQueueSize:   queue,
				HandlerConcurrency: conc,
			}, wskit.Hooks{
				OnMessage: func(*wskit.Conn, []byte) { w.hit() },
			})
			defer stop()

			clients := dialN(t, url, conns)
			defer func() {
				stop()
				closeAll(clients)
			}()

			start := time.Now()
			var wg sync.WaitGroup
			wg.Add(conns)
			for _, c := range clients {
				go func(c *websocket.Conn) {
					defer wg.Done()
					for j := 0; j < msgs; j++ {
						if err := c.WriteMessage(websocket.TextMessage, rawTextPayload); err != nil {
							return
						}
					}
				}(c)
			}
			wg.Wait()
			total := int64(conns * msgs)
			w.wait(t, conns*msgs)
			el := time.Since(start)

			t.Logf("连接=%-4d 消息=%-7d 耗时=%-10s 吞吐=%.0f msg/s（%.0f ns/msg）",
				conns, total, el, float64(total)/el.Seconds(), float64(el.Nanoseconds())/float64(total))
		})
	}
}

// TestHandlerConcurrencyScaling 慢 handler 下调整 HandlerConcurrency，观察并发处理上限。
func TestHandlerConcurrencyScaling(t *testing.T) {
	const (
		conns     = 8
		msgs      = 100
		slow      = 200 * time.Microsecond
		queue     = 4096
		totalMsgs = conns * msgs
	)
	for _, conc := range []int{1, 2, 4, 16, 64} {
		t.Run(fmt.Sprintf("conc=%d", conc), func(t *testing.T) {
			w := newWaiter(totalMsgs)
			hub, url, stop := startHub(t, wskit.Config{
				HandlerQueueSize:   queue,
				HandlerConcurrency: conc,
			}, wskit.Hooks{})
			defer stop()
			hub.Handle("/bench", func(*wskit.Context) {
				time.Sleep(slow)
				w.hit()
			})

			clients := dialN(t, url, conns)
			defer func() {
				stop()
				closeAll(clients)
			}()

			start := time.Now()
			var wg sync.WaitGroup
			wg.Add(conns)
			for _, c := range clients {
				go func(c *websocket.Conn) {
					defer wg.Done()
					for j := 0; j < msgs; j++ {
						if err := c.WriteMessage(websocket.TextMessage, routedPayload); err != nil {
							return
						}
					}
				}(c)
			}
			wg.Wait()
			w.wait(t, totalMsgs)
			el := time.Since(start)

			t.Logf("HandlerConcurrency=%-2d 消息=%-5d 耗时=%-10s 吞吐=%.0f msg/s（%.0f ns/msg）",
				conc, totalMsgs, el, float64(totalMsgs)/el.Seconds(), float64(el.Nanoseconds())/float64(totalMsgs))
		})
	}
}
