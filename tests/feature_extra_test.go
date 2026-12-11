package tests

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// 本文件补充现有功能测试未覆盖的路径：控制帧心跳、读超时、关闭上下文超时、
// 队列字节上限、钩子 panic、OnError、日志器、发送边界、连接快照与停机并发建连

// ---------------------------------------------------------------- 心跳与超时

// TestFeatureControlPingPong 校验客户端控制帧 PING 会被服务端回 PONG
func TestFeatureControlPingPong(t *testing.T) {
	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	pongCh := make(chan string, 1)
	ws.SetPongHandler(func(s string) error {
		select {
		case pongCh <- s:
		default:
		}
		return nil
	})

	if err := ws.WriteControl(websocket.PingMessage, []byte("hb"), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	// 控制帧由读循环处理，读取直到超时即可
	_ = ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		if _, _, err := ws.ReadMessage(); err != nil {
			break
		}
	}
	select {
	case got := <-pongCh:
		if got != "hb" {
			t.Fatalf("pong payload = %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("未收到 PONG")
	}
}

// TestFeatureServerPingKeepsAlive 校验服务端 PING 与客户端自动 PONG 能续期读超时
func TestFeatureServerPingKeepsAlive(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{
		ReadDeadline: 1500 * time.Millisecond,
		PingPeriod:   time.Second,
	}, wskit.Hooks{})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	// 必须持续读，gorilla 的默认 PING handler 才会自动回 PONG
	go func() {
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}()

	time.Sleep(2500 * time.Millisecond)
	if n := hub.Count(); n != 1 {
		t.Fatalf("心跳续期失败，连接数 = %d, want 1", n)
	}
}

// TestFeatureReadTimeout 校验客户端不回 PONG 时，读超时会关闭连接
func TestFeatureReadTimeout(t *testing.T) {
	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 300 * time.Millisecond}, wskit.Hooks{})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	// 覆盖默认 PING handler，不回 PONG
	ws.SetPingHandler(func(string) error { return nil })

	expectCloseCode(t, ws, websocket.CloseAbnormalClosure)
}

// TestFeatureCloseContextTimeout 校验 Hub.Close 在 handler 阻塞时按 ctx 超时返回
func TestFeatureCloseContextTimeout(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnMessage: func(*wskit.Conn, []byte) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		},
	})
	ws := dialWS(t, url)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		teardown(stop, []*websocket.Conn{ws})
	}()

	if err := ws.WriteMessage(websocket.TextMessage, []byte("hold")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("handler 未开始执行")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := hub.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close err = %v, want DeadlineExceeded", err)
	}

	close(release)
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 0 })
}

// ---------------------------------------------------------------- 队列保护

// TestFeatureQueueBytesLimit 校验按字节上限判定慢消费者
func TestFeatureQueueBytesLimit(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	_, url, stop := startHub(t, wskit.Config{
		ReadLimit:          4096, // 与字节上限对齐：单帧合法，多帧累计超限才判定慢消费者
		ReadDeadline:       10 * time.Second,
		HandlerConcurrency: 1,
		HandlerQueueSize:   100,
		HandlerQueueBytes:  4096,
	}, wskit.Hooks{
		OnMessage: func(*wskit.Conn, []byte) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
		},
	})
	ws := dialWS(t, url)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		teardown(stop, []*websocket.Conn{ws})
	}()

	if err := ws.WriteMessage(websocket.TextMessage, []byte("hold")); err != nil {
		t.Fatalf("write hold: %v", err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("handler 未开始执行")
	}

	if err := ws.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("x", 4096))); err != nil {
		t.Fatalf("write big: %v", err)
	}
	// 单帧等于上限不会触发，再补一帧使累计字节超限
	if err := ws.WriteMessage(websocket.TextMessage, []byte("y")); err != nil {
		t.Fatalf("write extra: %v", err)
	}
	// 慢消费者走强制关闭：关闭帧立即写出，客户端应稳定收到 4003
	expectCloseCode(t, ws, wskit.CloseCodeSlowConsumer)
}

// TestFeatureQueueBytesDisabled 校验 HandlerQueueBytes=-1 时只按条数限制
func TestFeatureQueueBytesDisabled(t *testing.T) {
	var handled atomic.Int64
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	hub, url, stop := startHub(t, wskit.Config{
		ReadDeadline:       10 * time.Second,
		HandlerConcurrency: 1,
		HandlerQueueSize:   4,
		HandlerQueueBytes:  -1,
	}, wskit.Hooks{
		OnMessage: func(*wskit.Conn, []byte) {
			if handled.Add(1) == 1 {
				started <- struct{}{}
				<-release
			}
		},
	})
	ws := dialWS(t, url)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		teardown(stop, []*websocket.Conn{ws})
	}()

	if err := ws.WriteMessage(websocket.TextMessage, []byte("hold")); err != nil {
		t.Fatalf("write hold: %v", err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("handler 未开始执行")
	}

	// 关闭字节上限后，大消息应正常入队而不是断开连接
	if err := ws.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("y", 4096))); err != nil {
		t.Fatalf("write big: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if n := hub.Count(); n != 1 {
		t.Fatalf("连接被过早关闭，连接数 = %d", n)
	}

	close(release)
	waitCond(t, 3*time.Second, func() bool { return handled.Load() == 2 })

	if err := ws.WriteMessage(websocket.TextMessage, []byte("PING")); err != nil {
		t.Fatalf("write PING: %v", err)
	}
	if got := readTextMsg(t, ws); got != "PONG" {
		t.Fatalf("PING 响应 = %q, want PONG", got)
	}
}

// ---------------------------------------------------------------- 钩子与错误

// TestFeatureHookPanicRecovered 校验 OnConnect / OnClose 中的 panic 会被兜住并上报 OnError
func TestFeatureHookPanicRecovered(t *testing.T) {
	t.Run("OnConnect", func(t *testing.T) {
		errCh := make(chan error, 1)
		rawCh := make(chan string, 1)
		_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
			OnConnect: func(*wskit.Conn, *http.Request) { panic("connect-boom") },
			OnMessage: func(_ *wskit.Conn, data []byte) { rawCh <- string(data) },
			OnError: func(_ *wskit.Conn, err error) {
				select {
				case errCh <- err:
				default:
				}
			},
		})
		ws := dialWS(t, url)
		defer teardown(stop, []*websocket.Conn{ws})

		select {
		case err := <-errCh:
			if !strings.Contains(err.Error(), "OnConnect") || !strings.Contains(err.Error(), "connect-boom") {
				t.Fatalf("OnError = %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("OnConnect panic 未上报 OnError")
		}

		// panic 后连接仍可正常收消息
		if err := ws.WriteMessage(websocket.TextMessage, []byte("hi")); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case got := <-rawCh:
			if got != "hi" {
				t.Fatalf("消息 = %q", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("panic 后连接不可用")
		}
	})

	t.Run("OnClose", func(t *testing.T) {
		errCh := make(chan error, 1)
		hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
			OnClose: func(*wskit.Conn) { panic("close-boom") },
			OnError: func(_ *wskit.Conn, err error) {
				select {
				case errCh <- err:
				default:
				}
			},
		})
		ws := dialWS(t, url)
		defer teardown(stop, []*websocket.Conn{ws})
		waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })

		_ = ws.Close()

		// 正常关闭也可能先产生 1006 unexpected EOF 的 OnError，这里过滤出 OnClose panic 对应的错误
		deadline := time.After(3 * time.Second)
		for {
			select {
			case err := <-errCh:
				if strings.Contains(err.Error(), "OnClose") && strings.Contains(err.Error(), "close-boom") {
					return
				}
			case <-deadline:
				t.Fatal("OnClose panic 未上报 OnError")
			}
		}
	})
}

// TestFeatureOnErrorUnexpectedClose 校验异常断开（非正常关闭帧）会触发 OnError
func TestFeatureOnErrorUnexpectedClose(t *testing.T) {
	errCh := make(chan error, 1)
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnError: func(_ *wskit.Conn, err error) {
			select {
			case errCh <- err:
			default:
			}
		},
	})
	ws := dialWS(t, url)
	defer func() {
		_ = ws.Close()
		stop()
	}()
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })

	// 直接关闭底层 TCP，跳过关闭帧，服务端读到 unexpected EOF
	_ = ws.UnderlyingConn().Close()

	select {
	case <-errCh:
	case <-time.After(3 * time.Second):
		t.Fatal("异常断开未触发 OnError")
	}
}

// TestFeatureOnErrorReadLimit 校验消息超过 ReadLimit 时会触发 OnError 并上报 ErrReadLimit
//
// gorilla 在读超限时返回的是普通 error 而非 *CloseError，若只按异常关闭帧过滤会被静默丢弃
func TestFeatureOnErrorReadLimit(t *testing.T) {
	errCh := make(chan error, 1)
	_, url, stop := startHub(t, wskit.Config{ReadLimit: 16, ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnError: func(_ *wskit.Conn, err error) {
			select {
			case errCh <- err:
			default:
			}
		},
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	// 发送超过 16 字节上限的消息，服务端应关闭连接并上报读超限
	if err := ws.WriteMessage(websocket.TextMessage, []byte(strings.Repeat("x", 64))); err != nil {
		t.Fatalf("write: %v", err)
	}

	select {
	case err := <-errCh:
		if !errors.Is(err, websocket.ErrReadLimit) {
			t.Fatalf("OnError = %v, want ErrReadLimit", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("读超限未触发 OnError")
	}
}

// TestFeatureOnErrorHandlerPanic 校验路由 handler 中的 panic 会被兜住并通过 OnError 上报
func TestFeatureOnErrorHandlerPanic(t *testing.T) {
	errCh := make(chan error, 1)
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnError: func(_ *wskit.Conn, err error) {
			select {
			case errCh <- err:
			default:
			}
		},
	})
	hub.Handle("/boom", func(*wskit.Context) { panic("handler-boom") })

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	body, _ := json.Marshal(map[string]any{"route": "/boom", "data": nil})
	if err := ws.WriteMessage(websocket.TextMessage, body); err != nil {
		t.Fatalf("write: %v", err)
	}

	select {
	case err := <-errCh:
		if !strings.Contains(err.Error(), "panic in handler") || !strings.Contains(err.Error(), "handler-boom") {
			t.Fatalf("OnError = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("handler panic 未触发 OnError")
	}

	// panic 只影响当前消息，连接仍应存活
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })
}

// recordingLogger 用于验证 SetLogger 生效
type recordingLogger struct {
	mu      sync.Mutex
	entries []string
}

func (l *recordingLogger) add(level, msg string) {
	l.mu.Lock()
	l.entries = append(l.entries, level+" "+msg)
	l.mu.Unlock()
}

func (l *recordingLogger) Debug(msg string, _ ...any) { l.add("debug", msg) }
func (l *recordingLogger) Info(msg string, _ ...any)  { l.add("info", msg) }
func (l *recordingLogger) Warn(msg string, _ ...any)  { l.add("warn", msg) }
func (l *recordingLogger) Error(msg string, _ ...any) { l.add("error", msg) }

func (l *recordingLogger) countContains(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, e := range l.entries {
		if strings.Contains(e, sub) {
			n++
		}
	}
	return n
}

// TestFeatureSetLogger 校验自定义日志器生效，且 nil / 类型化 nil 不会覆盖已有日志器
func TestFeatureSetLogger(t *testing.T) {
	lg := &recordingLogger{}
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
	defer stop()
	hub.SetLogger(lg)
	hub.Handle("/boom", func(*wskit.Context) { panic("boom") })

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})
	send := func() {
		body, _ := json.Marshal(map[string]any{"route": "/boom", "data": nil})
		if err := ws.WriteMessage(websocket.TextMessage, body); err != nil {
			t.Fatalf("write: %v", err)
		}
	}

	send()
	waitCond(t, 3*time.Second, func() bool { return lg.countContains("panic in handler") >= 1 })

	// 类型化 nil 指针应被忽略，不能把日志器置空
	hub.SetLogger((*recordingLogger)(nil))
	send()
	waitCond(t, 3*time.Second, func() bool { return lg.countContains("panic in handler") >= 2 })

	// 普通 nil 同样忽略
	hub.SetLogger(nil)
}

// ---------------------------------------------------------------- 发送边界与快照

// TestFeatureSendEdgeCases 覆盖发送 API 的边界参数与错误聚合
func TestFeatureSendEdgeCases(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)

	u1web := dialWSQuery(t, url, "uid=u1&client=web")
	u1app := dialWSQuery(t, url, "uid=u1&client=app")
	defer teardown(stop, []*websocket.Conn{u1web, u1app})
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 2 })

	cweb := hub.ConnByUserClient("u1", "web")

	// pred 为 nil 时发送给全部本机连接
	if err := hub.SendFilter(wskit.Text("f1"), nil); err != nil {
		t.Fatalf("SendFilter(nil): %v", err)
	}
	if got := readTextMsg(t, u1web); got != "f1" {
		t.Fatalf("u1web = %q", got)
	}
	if got := readTextMsg(t, u1app); got != "f1" {
		t.Fatalf("u1app = %q", got)
	}

	// 多用户中包含不存在的用户：返回 ErrConnNotFound，但有效用户仍收到
	if err := hub.SendMultiUser([]string{"u1", "ghost"}, wskit.Text("f2")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendMultiUser err = %v", err)
	}
	if got := readTextMsg(t, u1web); got != "f2" {
		t.Fatalf("u1web = %q", got)
	}
	if got := readTextMsg(t, u1app); got != "f2" {
		t.Fatalf("u1app = %q", got)
	}

	// 按客户端类型发送
	if err := hub.SendUserClient("u1", "app", wskit.Text("f3")); err != nil {
		t.Fatalf("SendUserClient: %v", err)
	}
	if got := readTextMsg(t, u1app); got != "f3" {
		t.Fatalf("u1app = %q", got)
	}

	// 不存在的用户 / 客户端类型
	if err := hub.SendUserClient("ghost", "web", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendUserClient ghost err = %v", err)
	}
	if err := hub.SendConn("", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendConn 空 ID err = %v", err)
	}

	// SendTextRaw
	if err := cweb.SendTextRaw([]byte("raw")); err != nil {
		t.Fatalf("SendTextRaw: %v", err)
	}
	if mt, data := readMsg(t, u1web); mt != websocket.TextMessage || string(data) != "raw" {
		t.Fatalf("SendTextRaw = type:%d data:%q", mt, data)
	}

	// 不可序列化的 JSON 值
	if err := cweb.SendJSON(make(chan int)); err == nil {
		t.Fatal("SendJSON 对不可序列化值应返回错误")
	}

	// 空列表 / 全部不匹配：不返回错误
	if err := hub.SendMultiConn(nil, wskit.Text("x")); err != nil {
		t.Fatalf("SendMultiConn(empty) = %v", err)
	}
	if err := hub.SendMultiUser(nil, wskit.Text("x")); err != nil {
		t.Fatalf("SendMultiUser(empty) = %v", err)
	}
	if err := hub.SendFilter(wskit.Text("x"), func(*wskit.Conn) bool { return false }); err != nil {
		t.Fatalf("SendFilter(no match) = %v", err)
	}

	// 末尾反向校验：不应再有消息
	expectNoMessage(t, u1web, 150*time.Millisecond)
	expectNoMessage(t, u1app, 150*time.Millisecond)
}

// TestFeatureConnsSnapshot 校验 Conns 返回本机全部连接快照且与按 ID 查询一致
func TestFeatureConnsSnapshot(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)

	ws1 := dialWSQuery(t, url, "uid=u1&client=web")
	ws2 := dialWSQuery(t, url, "uid=u1&client=app")
	ws3 := dialWSQuery(t, url, "uid=u2&client=web")
	defer teardown(stop, []*websocket.Conn{ws1, ws2, ws3})
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 3 })

	conns := hub.Conns()
	if len(conns) != 3 {
		t.Fatalf("Conns 长度 = %d, want 3", len(conns))
	}
	seen := make(map[string]bool, 3)
	for _, c := range conns {
		if seen[c.ConnID()] {
			t.Fatalf("重复连接 %q", c.ConnID())
		}
		seen[c.ConnID()] = true
		if hub.ConnByID(c.ConnID()) != c {
			t.Fatalf("ConnByID(%q) 与快照不一致", c.ConnID())
		}
	}
}

// TestFeatureNodeIDLocal 校验单机模式下节点 ID 的默认值与设置语义
func TestFeatureNodeIDLocal(t *testing.T) {
	h := wskit.New()
	defer func() { _ = h.Close(context.Background()) }()

	id := h.NodeID()
	if id == "" {
		t.Fatal("默认节点 ID 为空")
	}
	if err := h.SetNodeID(""); err != nil {
		t.Fatalf("SetNodeID(\"\"): %v", err)
	}
	if h.NodeID() != id {
		t.Fatalf("空 ID 不应修改节点 ID")
	}
	if err := h.SetNodeID("node-local"); err != nil {
		t.Fatalf("SetNodeID: %v", err)
	}
	if h.NodeID() != "node-local" {
		t.Fatalf("NodeID = %q", h.NodeID())
	}

	h2 := wskit.New()
	defer func() { _ = h2.Close(context.Background()) }()
	if h2.NodeID() == h.NodeID() {
		t.Fatal("不同 Hub 的随机节点 ID 不应相同")
	}
}

// TestFeatureUpgradeAfterClose 校验 Hub 关闭后直接调用 Upgrade 返回 ErrClosed
func TestFeatureUpgradeAfterClose(t *testing.T) {
	hub := wskit.New()
	if err := hub.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	if err := hub.Upgrade(rec, req); !errors.Is(err, wskit.ErrClosed) {
		t.Fatalf("Upgrade err = %v, want ErrClosed", err)
	}
}

// TestFeatureCloseDuringUpgradeStorm 校验停机与并发建连同时发生时不漏关连接
//
// 覆盖 Hub.Close 与 Hub.Upgrade 的竞态：Close 置位 closed 后只遍历一次连接池，
// 若新连接在其所在分片被扫过之后才入池，就会漏关并导致 wg.Wait() 永远等不到它。
// Upgrade 在 pool.add 之后复查 closed，命中则自行回滚入池、写 1001 关闭帧并关闭底层连接。
//
// 断言两点：
//  1. Hub.Close 在超时前返回 nil（未命中修复时会因残留连接而超时返回 ctx.Err()）；
//  2. 关闭完成后连接池为空（无残留连接）。
//
// 该用例靠「并发建连 + 在洪峰中掐时机停机」撞窗口，属于概率性护栏：
// 15 轮 × 100 并发既能把命中率做高，也能把耗时控制在 1s 左右。
func TestFeatureCloseDuringUpgradeStorm(t *testing.T) {
	const (
		rounds = 15
		dials  = 100
	)

	for round := 0; round < rounds; round++ {
		hub, url, stop := startHub(t, wskit.Config{}, wskit.Hooks{})

		var mu sync.Mutex
		clients := make([]*websocket.Conn, 0, dials)
		var wg sync.WaitGroup
		for range dials {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ws, _, err := newDialer().Dial(url, nil)
				if err != nil {
					return // 停机后握手失败属于预期
				}
				mu.Lock()
				clients = append(clients, ws)
				mu.Unlock()
			}()
		}

		// 让一部分连接先完成握手，再把停机时机落在建连洪峰中间
		time.Sleep(time.Duration(round%4) * time.Millisecond)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := hub.Close(ctx)
		cancel()
		if err != nil {
			t.Fatalf("第 %d 轮 Hub.Close 未按时返回：%v", round, err)
		}
		if n := hub.Count(); n != 0 {
			t.Fatalf("第 %d 轮停机后残留连接 %d 条", round, n)
		}

		wg.Wait()
		closeAll(clients)
		stop()
	}
}

// TestFeatureSendQueueFull 校验发送队列满时 Send 立即返回 ErrSendQueueFull：
// 批量发送 API 的聚合错误可用 errors.Is 识别该原因，且发送失败不会关闭连接
func TestFeatureSendQueueFull(t *testing.T) {
	hub, url, conns, stop := startHubBlockingWriteWithConfig(t,
		wskit.Config{SendQueueSize: 1},
		wskit.Hooks{OnConnAuthn: testAuth})

	ws := dialWSQuery(t, url, "uid=u1")
	defer func() {
		_ = ws.Close()
		stop()
	}()

	// "failed" 被写协程取走并阻塞在首次 Write 上，发送队列此时为空
	bc := blockFirstWrite(t, hub, conns)
	c := hub.Conns()[0]

	// 唯一槽位被占满后，后续发送应立即失败而不是阻塞
	if err := c.SendText("q1"); err != nil {
		t.Fatalf("SendText(q1): %v", err)
	}
	if err := c.SendText("q2"); !errors.Is(err, wskit.ErrSendQueueFull) {
		t.Fatalf("队列满 Send err = %v, want ErrSendQueueFull", err)
	}

	// 批量发送的聚合错误同样能识别出队列满
	err := hub.SendUser("u1", wskit.Text("q3"))
	if !errors.Is(err, wskit.ErrSendQueueFull) {
		t.Fatalf("SendUser err = %v, want ErrSendQueueFull", err)
	}
	if err == nil || !strings.Contains(err.Error(), "queueFull=1") {
		t.Fatalf("聚合错误文本 = %v, want 含 queueFull=1", err)
	}

	// 发送队列满不应被当作连接异常
	if n := hub.Count(); n != 1 {
		t.Fatalf("连接数 = %d, want 1", n)
	}
	if c.IsSendClosed() {
		t.Fatal("队列满不应关闭发送侧")
	}

	bc.release <- errors.New("forced write failure")
}

// TestFeaturePingPeriodClamped 校验 PingPeriod 不小时会按 ReadDeadline 自动钳制：
// 即使配置了大于读超时的心跳周期，空闲连接也能被心跳续期而不被误判断开
func TestFeaturePingPeriodClamped(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{
		ReadDeadline: time.Second,
		PingPeriod:   10 * time.Second, // 大于读超时，NewWithConfig 会钳制为 500ms
	}, wskit.Hooks{})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	// 必须持续读，gorilla 默认 PING handler 才会自动回 PONG
	go func() {
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}()

	// 超过一个读超时后连接仍在，说明心跳周期已被钳制到读超时以内
	time.Sleep(1800 * time.Millisecond)
	if n := hub.Count(); n != 1 {
		t.Fatalf("空闲连接被误断开，连接数 = %d, want 1", n)
	}
}
