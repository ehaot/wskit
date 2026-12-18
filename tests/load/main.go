// 独立压测工具：服务端与客户端分进程部署，用于跨机器 / 多容器验证容量
//
// 与 tests/bench 的区别：bench 的客户端与服务端同进程，受客户端 syscall 与
// Windows 16384 临时端口限制；本工具可把客户端放进多个容器，各自持有独立 IP，
// 从而突破单机端口上限，测出服务端真实吞吐与连接容量
//
// 用法：
//
//	wskit-load -mode server -addr :9000 [-slow 200us] [-conc 2] [-workers 1024]
//	wskit-load -mode client -url ws://server:9000/ws -conns 32 -duration 8s
//	wskit-load -mode client -url ws://server:9000/ws -conns 2500 -hold 30s
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

var received atomic.Int64

// 客户端收到的关闭码统计，用于验证大规模场景下关闭帧是否送达
var (
	closeMu    sync.Mutex
	closeStats = map[int]int{}
)

func recordClose(err error) {
	code := -1 // 非 CloseError（常见于客户端主动关闭后的本地错误）
	var ce *websocket.CloseError
	if errors.As(err, &ce) {
		code = ce.Code
	}
	closeMu.Lock()
	closeStats[code]++
	closeMu.Unlock()
}

func snapshotCloseStats() map[int]int {
	closeMu.Lock()
	defer closeMu.Unlock()
	out := make(map[int]int, len(closeStats))
	for k, v := range closeStats {
		out[k] = v
	}
	return out
}

func main() {
	mode := flag.String("mode", "server", "server 或 client")
	addr := flag.String("addr", ":9000", "server 监听地址")
	wsURL := flag.String("url", "ws://server:9000/ws", "client 连接地址")
	conns := flag.Int("conns", 32, "client 建立的连接数")
	msgs := flag.Int("msgs", 1000, "每个连接发送的消息数（duration=0 时生效）")
	duration := flag.Duration("duration", 0, "持续发送时长，>0 时忽略 msgs")
	hold := flag.Duration("hold", 0, "仅建立连接并保持，用于容量测试")
	payloadSize := flag.Int("payload", 64, "data 字段的字节数")
	rate := flag.Int("rate", 0, "每连接每秒消息数，0 表示不限速")
	slow := flag.Duration("slow", 0, "server handler 的模拟阻塞时长")
	conc := flag.Int("conc", 0, "server 的 HandlerConcurrency，0 表示用库默认值")
	queue := flag.Int("queue", 64, "server 的 HandlerQueueSize")
	workers := flag.Int("workers", 0, "server 的 WorkerCount，0 表示用库默认值")
	flag.Parse()

	switch *mode {
	case "server":
		runServer(*addr, *slow, *conc, *queue, *workers)
	case "client":
		runClient(*wsURL, *conns, *msgs, *duration, *hold, *payloadSize, *rate)
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", *mode)
		os.Exit(2)
	}
}

func runServer(addr string, slow time.Duration, conc, queue, workers int) {
	cfg := wskit.Config{HandlerQueueSize: queue}
	if conc > 0 {
		cfg.HandlerConcurrency = conc
	}
	if workers > 0 {
		cfg.WorkerCount = workers
	}
	hub := wskit.NewWithConfig(cfg)
	hub.SetLogger(noopLogger{})
	hub.Handle("/bench", func(*wskit.Context) {
		if slow > 0 {
			time.Sleep(slow)
		}
		received.Add(1)
	})

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("gc") == "1" {
			runtime.GC()
		}
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"conns":      hub.Count(),
			"received":   received.Load(),
			"goroutines": runtime.NumGoroutine(),
			"heapMB":     float64(m.HeapAlloc) / (1 << 20),
			"stackMB":    float64(m.StackInuse) / (1 << 20),
		})
	})
	// 向本机全部连接广播一条消息，验证大规模下的发送路径
	mux.HandleFunc("/broadcast", func(w http.ResponseWriter, r *http.Request) {
		size, _ := strconv.Atoi(r.URL.Query().Get("size"))
		if size <= 0 {
			size = 64
		}
		err := hub.SendAll(wskit.Text(strings.Repeat("x", size)))
		_ = json.NewEncoder(w).Encode(map[string]any{"conns": hub.Count(), "err": fmt.Sprint(err)})
	})
	// 分批主动移除本机全部连接，验证大规模下的优雅关闭与关闭帧送达
	mux.HandleFunc("/removeall", func(w http.ResponseWriter, r *http.Request) {
		conns := hub.Conns()
		go func() {
			for i := 0; i < len(conns); i += 200 {
				end := min(i+200, len(conns))
				for _, c := range conns[i:end] {
					_ = hub.Remove(c.ConnID())
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
		_ = json.NewEncoder(w).Encode(map[string]any{"accepted": len(conns)})
	})

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintf(os.Stderr, "listen: %v\n", err)
			os.Exit(1)
		}
	}()
	fmt.Printf("server listening on %s\n", addr)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	_ = hub.Close(ctx)
}

func runClient(url string, conns, msgs int, duration, hold time.Duration, payloadSize, rate int) {
	payload := []byte(`{"route":"/bench","data":"` + strings.Repeat("a", payloadSize) + `"}`)
	dialer := &websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		ReadBufferSize:   4096,
		WriteBufferSize:  4096,
	}

	connsArr := make([]*websocket.Conn, conns)
	errCh := make(chan error, conns)
	sem := make(chan struct{}, 128)
	var dialWG sync.WaitGroup
	for i := 0; i < conns; i++ {
		dialWG.Add(1)
		go func(i int) {
			defer dialWG.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			c, _, err := dialer.Dial(url, nil)
			if err != nil {
				errCh <- err
				return
			}
			connsArr[i] = c
		}(i)
	}
	dialWG.Wait()
	close(errCh)

	ok := 0
	for c := range connsArr {
		if connsArr[c] != nil {
			ok++
		}
	}
	if ok != conns {
		var first error
		for err := range errCh {
			first = err
			break
		}
		fmt.Fprintf(os.Stderr, "dialed %d/%d: %v\n", ok, conns, first)
		closeConns(connsArr)
		os.Exit(1)
	}

	// 读取协程负责处理服务端 PING/PONG 与关闭帧；无业务回包时几乎零开销
	var readers sync.WaitGroup
	for _, c := range connsArr {
		readers.Add(1)
		go func(c *websocket.Conn) {
			defer readers.Done()
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					recordClose(err)
					return
				}
			}
		}(c)
	}

	if hold > 0 {
		fmt.Printf(`{"event":"ready","conns":%d}`+"\n", conns)
		time.Sleep(hold)
		closeConns(connsArr)
		readers.Wait()
		b, _ := json.Marshal(map[string]any{
			"event":      "hold-done",
			"conns":      conns,
			"closeCodes": snapshotCloseStats(),
		})
		fmt.Println(string(b))
		return
	}

	start := time.Now()
	deadline := start.Add(duration)
	var sent atomic.Int64
	var errMu sync.Mutex
	var errConns int
	var firstErr error
	var wg sync.WaitGroup
	for _, c := range connsArr {
		wg.Add(1)
		go func(c *websocket.Conn) {
			defer wg.Done()
			n := 0

			// 限速模式：tick 间隔按 rate 反推（下限 1ms），再用浮点累计额度发放，
			// 保证任意 rate（含 <1000/s）都准确；单批仍远小于默认 handler 队列深度
			if rate > 0 && duration > 0 {
				tick := time.Second / time.Duration(rate)
				if tick < time.Millisecond {
					tick = time.Millisecond
				}
				perTick := float64(rate) * tick.Seconds()
				acc := 0.0
				ticker := time.NewTicker(tick)
				defer ticker.Stop()
				for {
					select {
					case <-ticker.C:
						acc += perTick
						batch := int(acc)
						acc -= float64(batch)
						for k := 0; k < batch; k++ {
							if err := c.WriteMessage(websocket.TextMessage, payload); err != nil {
								errMu.Lock()
								errConns++
								if firstErr == nil {
									firstErr = err
								}
								errMu.Unlock()
								return
							}
							n++
							sent.Add(1)
						}
						if time.Now().After(deadline) {
							return
						}
					}
				}
			}

			for {
				if duration > 0 {
					if time.Now().After(deadline) {
						return
					}
				} else if n >= msgs {
					return
				}
				if err := c.WriteMessage(websocket.TextMessage, payload); err != nil {
					errMu.Lock()
					errConns++
					if firstErr == nil {
						firstErr = err
					}
					errMu.Unlock()
					return
				}
				n++
				sent.Add(1)
			}
		}(c)
	}
	wg.Wait()
	elapsed := time.Since(start)

	closeConns(connsArr)
	readers.Wait()

	out := map[string]any{
		"event":      "done",
		"conns":      conns,
		"sent":       sent.Load(),
		"elapsed":    elapsed.Seconds(),
		"qps":        float64(sent.Load()) / elapsed.Seconds(),
		"errConns":   errConns,
		"closeCodes": snapshotCloseStats(),
	}
	if firstErr != nil {
		out["firstErr"] = firstErr.Error()
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}

func closeConns(conns []*websocket.Conn) {
	for _, c := range conns {
		if c != nil {
			_ = c.Close()
		}
	}
}

// noopLogger 压测时屏蔽库内日志，避免日志 IO 干扰吞吐
type noopLogger struct{}

func (noopLogger) Debug(string, ...any) {}
func (noopLogger) Info(string, ...any)  {}
func (noopLogger) Warn(string, ...any)  {}
func (noopLogger) Error(string, ...any) {}
