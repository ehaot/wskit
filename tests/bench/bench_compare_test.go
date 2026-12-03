package bench

// 本文件是 wskit 与 melody（github.com/olahol/melody）的横向对比基准。
//
// 两边都是真实 TCP + 真实 WebSocket 握手 + 真实回显链路：
//   - wskit：OnMessage 中 c.Send 回写同一条消息
//   - melody：HandleMessage 中 s.Write 回写同一条消息
//
// 覆盖指标：执行时间（ns/op）、内存分配（B/op、allocs/op）、
// 每连接内存占用、并发扩展（msg/s）、最大连接数。

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
	"github.com/olahol/melody"
)

// comparePayload 是两边共用的回显负载，约 45 字节。
const comparePayload = `{"hello":"wskit","n":1234567890}`

// compareImpl 描述一个被测实现。
type compareImpl struct {
	name  string
	start func(tb testing.TB) (url string, stop func())
}

func compareImpls() []compareImpl {
	return []compareImpl{
		{name: "wskit", start: startWskitEcho},
		{name: "melody", start: startMelodyEcho},
	}
}

// startWskitEcho 启动 wskit 回显服务。
func startWskitEcho(tb testing.TB) (string, func()) {
	tb.Helper()
	hub := wskit.NewWithConfig(wskit.Config{
		ReadDeadline:  60 * time.Second,
		WriteDeadline: 10 * time.Second,
	})
	hub.SetHooks(wskit.Hooks{
		OnMessage: func(c *wskit.Conn, data []byte) {
			_ = c.Send(wskit.Message{Type: websocket.TextMessage, Data: data})
		},
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	}))
	return wsURL(srv.URL), func() {
		srv.Close()
		_ = hub.Close(tb.Context())
	}
}

// startMelodyEcho 启动 melody 回显服务，配置与 melody 默认值一致。
func startMelodyEcho(tb testing.TB) (string, func()) {
	tb.Helper()
	m := melody.New()
	m.HandleMessage(func(s *melody.Session, msg []byte) {
		_ = s.Write(msg)
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = m.HandleRequest(w, r)
	}))
	return wsURL(srv.URL), func() {
		srv.Close()
		_ = m.Close()
	}
}

// dialCompare 建立一条对比用连接，并清除读超时（基准自行控制生命周期）。
func dialCompare(tb testing.TB, url string) *websocket.Conn {
	tb.Helper()
	c, _, err := newDialer().Dial(url, nil)
	if err != nil {
		tb.Fatalf("连接失败：%v", err)
	}
	_ = c.SetReadDeadline(time.Time{})
	return c
}

// BenchmarkCompareEcho 单连接一问一答的执行时间与内存分配。
func BenchmarkCompareEcho(b *testing.B) {
	payload := []byte(comparePayload)
	for _, impl := range compareImpls() {
		b.Run(impl.name, func(b *testing.B) {
			url, stop := impl.start(b)
			defer stop()
			ws := dialCompare(b, url)
			defer ws.Close()

			// 预热一次，避免把首次握手/调度的抖动算进结果
			if err := ws.WriteMessage(websocket.TextMessage, payload); err != nil {
				b.Fatalf("预热写失败：%v", err)
			}
			if _, _, err := ws.ReadMessage(); err != nil {
				b.Fatalf("预热读失败：%v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := ws.WriteMessage(websocket.TextMessage, payload); err != nil {
					b.Fatalf("写失败：%v", err)
				}
				if _, _, err := ws.ReadMessage(); err != nil {
					b.Fatalf("读失败：%v", err)
				}
			}
		})
	}
}

// TestCompareThroughput 并发扩展：不同连接数下的回显吞吐（msg/s）。
func TestCompareThroughput(t *testing.T) {
	const perConn = 300
	for _, impl := range compareImpls() {
		url, stop := impl.start(t)
		for _, conns := range []int{1, 4, 16, 64, 128} {
			rate, elapsed := runEchoLoad(t, url, conns, perConn)
			t.Logf("%-7s conns=%-3d  %8.0f msg/s  (%d 条消息耗时 %v)",
				impl.name, conns, rate, conns*perConn, elapsed.Round(time.Millisecond))
		}
		stop()
	}
}

// runEchoLoad 建立 n 条连接，每条连接串行发 perConn 条并等待回显。
func runEchoLoad(t *testing.T, url string, n, perConn int) (float64, time.Duration) {
	t.Helper()
	clients := dialN(t, url, n)
	defer closeAll(clients)

	payload := []byte(comparePayload)
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	start := time.Now()
	for _, ws := range clients {
		wg.Add(1)
		go func(ws *websocket.Conn) {
			defer wg.Done()
			for i := 0; i < perConn; i++ {
				if err := ws.WriteMessage(websocket.TextMessage, payload); err != nil {
					errCh <- err
					return
				}
				if _, _, err := ws.ReadMessage(); err != nil {
					errCh <- err
					return
				}
			}
		}(ws)
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(errCh)
	for err := range errCh {
		t.Fatalf("回显失败：%v", err)
	}
	return float64(n*perConn) / elapsed.Seconds(), elapsed
}

// TestCompareMemoryPerConnection 每连接堆/栈内存与协程数。
//
// 注意：客户端与服务端同进程，堆/栈增量包含客户端连接的固定开销；
// 两种实现的客户端开销相同，因此差值可直接横向比较，绝对值偏高。
func TestCompareMemoryPerConnection(t *testing.T) {
	n := envInt("BENCH_COMPARE_MEM_CONNS", 1000)
	for _, impl := range compareImpls() {
		url, stop := impl.start(t)

		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		g0 := runtime.NumGoroutine()

		clients := dialN(t, url, n)

		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		g1 := runtime.NumGoroutine()

		// MemStats 字段是无符号的，GC 后可能变小，先转成有符号再算差值
		heapKB := float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / float64(n) / 1024
		stackKB := float64(int64(after.StackInuse)-int64(before.StackInuse)) / float64(n) / 1024
		goroutines := float64(g1-g0) / float64(n)
		t.Logf("%-7s conns=%-4d  heap=%.2f KB/conn  stack=%.2f KB/conn  goroutine=%.2f/conn",
			impl.name, n, heapKB, stackKB, goroutines)

		stop()
		closeAll(clients)
		runtime.GC()
	}
}

// TestCompareMaxConnections 最大连接数（受本机端口与系统资源限制）。
func TestCompareMaxConnections(t *testing.T) {
	limit := envInt("BENCH_COMPARE_MAX_CONNS", 1000)
	for _, impl := range compareImpls() {
		url, stop := impl.start(t)
		d := newDialer()
		conns := make([]*websocket.Conn, 0, limit)
		start := time.Now()
		for len(conns) < limit {
			c, _, err := d.Dial(url, nil)
			if err != nil {
				break
			}
			conns = append(conns, c)
		}
		elapsed := time.Since(start)
		rate := float64(len(conns)) / elapsed.Seconds()
		t.Logf("%-7s 建立 %d/%d 条连接，耗时 %v（%.0f conn/s）",
			impl.name, len(conns), limit, elapsed.Round(time.Millisecond), rate)

		// 服务端先关，避免客户端 TIME_WAIT 与万级连接拆除的线程风暴
		stop()
		closeAll(conns)
		runtime.GC()
	}
}
