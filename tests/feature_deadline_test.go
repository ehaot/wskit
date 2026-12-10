package tests

// 本文件用于实测 refreshReadDeadline 的「唤醒被续期覆盖」竞态：
//   - 心跳续期覆盖关闭唤醒（TestCloseWakeupOverwrittenByHeartbeat）；
//   - readPump 启动续期覆盖写失败唤醒（TestReadDeadlineNotRefreshedAfterWriteFailure）。
//
// 竞态本质（先检查后设值 TOCTOU）：
//   1. readPump 在处理控制帧（PING/PONG）时调用 refreshReadDeadline：
//      先 IsClosing()==false，然后 SetReadDeadline(now + ReadDeadline)；
//   2. 两次操作之间，另一协程调用 beginClose，执行 SetReadDeadline(now) 唤醒读侧；
//   3. refreshReadDeadline 随后把 now 覆盖成 now+ReadDeadline；
//   4. handler 返回后 ReadMessage 继续阻塞，readPump 无法及时退出，
//      导致 remove/OnClose/注销/worker 回收最多被延迟一个 ReadDeadline。
//
// 真实环境该窗口只有亚微秒级、心跳约 30s 一次，概率极低；
// 本用例通过在服务端 net.Conn 的 SetReadDeadline 上注入一段可控延迟，
// 把第 1、2 步之间的窗口放大到毫秒级，从而确定性地复现该覆盖，
// 并用「Close -> OnClose」时延作为可量化指标：
//   - 修复前：时延接近 ReadDeadline（约 1s）；
//   - 修复后：时延接近注入延迟 + 关闭开销（数十毫秒）。

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// deadlineHook 控制服务端 SetReadDeadline 的注入延迟
//
// 仅对「未来时间点」的第一次 SetReadDeadline 生效并只生效一次，用来放大竞态窗口；
// 对唤醒读侧时传入的 now 不生效，保证唤醒本身不受干扰。
type deadlineHook struct {
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	delay   time.Duration
}

// arm 武装下一次「未来读超时设置」，返回进入延迟时的通知通道
func (h *deadlineHook) arm(d time.Duration) chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	ch := make(chan struct{}, 1)
	h.armed = true
	h.entered = ch
	h.delay = d
	return ch
}

// maybeDelay 在武装状态下对未来的读超时设置先通知再睡眠，制造竞态窗口
func (h *deadlineHook) maybeDelay(t time.Time) {
	if t.IsZero() || !t.After(time.Now()) {
		return
	}
	h.mu.Lock()
	if !h.armed {
		h.mu.Unlock()
		return
	}
	h.armed = false
	ch := h.entered
	d := h.delay
	h.mu.Unlock()

	ch <- struct{}{}
	time.Sleep(d)
}

// hookConn 包装真实 net.Conn，只在 SetReadDeadline 上注入延迟
type hookConn struct {
	net.Conn
	h *deadlineHook
}

func (c *hookConn) SetReadDeadline(t time.Time) error {
	c.h.maybeDelay(t)
	return c.Conn.SetReadDeadline(t)
}

// hookListener 把 Accept 到的连接替换为 hookConn
type hookListener struct {
	net.Listener
	h *deadlineHook
}

func (l *hookListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &hookConn{Conn: c, h: l.h}, nil
}

// runCloseWakeupOnce 执行一次完整实验，返回 Close 到 OnClose 的时延
//
// injected 为注入的竞态窗口大小；cfg.ReadDeadline 决定「覆盖失败」时的最大延迟。
func runCloseWakeupOnce(t *testing.T, injected, readDeadline time.Duration) time.Duration {
	t.Helper()

	hook := &deadlineHook{}
	ready := make(chan struct{}, 1)  // readPump 已开始读业务的确认
	closed := make(chan time.Time, 1) // OnClose 时间戳

	hub := wskit.NewWithConfig(wskit.Config{ReadDeadline: readDeadline})
	hub.SetHooks(wskit.Hooks{
		OnMessage: func(*wskit.Conn, []byte) { signal(ready) },
		OnClose:   func(*wskit.Conn) { closed <- time.Now() },
	})

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	}))
	srv.Listener = &hookListener{Listener: srv.Listener, h: hook}
	srv.Start()
	defer func() {
		srv.Close()
		_ = hub.Close(context.Background())
	}()

	client, _, err := newDialer().Dial(wsURL(srv.URL), nil)
	if err != nil {
		t.Fatalf("连接失败：%v", err)
	}
	defer client.Close()

	// 发一条普通文本，确认 readPump 已完成启动期 refreshReadDeadline 并进入读循环
	if err := client.WriteMessage(websocket.TextMessage, []byte("hi")); err != nil {
		t.Fatalf("写文本失败：%v", err)
	}
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("等待 readPump 就绪超时")
	}

	// 武装延迟，然后由客户端发一个协议层 PING 触发服务端 PingHandler -> refreshReadDeadline
	entered := hook.arm(injected)
	if err := client.WriteControl(websocket.PingMessage, []byte("p"), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("写 PING 失败：%v", err)
	}
	select {
	case <-entered: // 服务端已进入「已检查未设值」的窗口并开始睡眠
	case <-time.After(3 * time.Second):
		t.Fatal("等待服务端进入续期窗口超时")
	}

	// 在窗口内发起关闭：beginClose 内执行 SetReadDeadline(now) 唤醒读侧
	server := hub.Conns()[0]
	t0 := time.Now()
	server.Close()

	select {
	case t1 := <-closed:
		return t1.Sub(t0)
	case <-time.After(readDeadline + 3*time.Second):
		t.Fatalf("等待 OnClose 超时（关闭被长时间阻塞）")
		return 0
	}
}

// signal 非阻塞写信号
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// TestCloseWakeupOverwrittenByHeartbeat 验证心跳续期不会覆盖关闭唤醒
//
// 判定标准：注入 50ms 窗口、ReadDeadline=1s 时，Close->OnClose 时延必须明显小于
// ReadDeadline（取 400ms 作为分界线）。修复前该用例会因时延接近 1s 而失败。
func TestCloseWakeupOverwrittenByHeartbeat(t *testing.T) {
	const (
		injected     = 50 * time.Millisecond
		readDeadline = time.Second
		threshold    = 400 * time.Millisecond
		runs         = 5
	)

	for i := 0; i < runs; i++ {
		latency := runCloseWakeupOnce(t, injected, readDeadline)
		t.Logf("第 %d 次：Close->OnClose 时延 = %v", i+1, latency.Round(time.Millisecond))
		if latency >= threshold {
			t.Fatalf("第 %d 次关闭被心跳续期覆盖：时延 %v >= 阈值 %v（覆盖后需等满 ReadDeadline %v）",
				i+1, latency.Round(time.Millisecond), threshold, readDeadline)
		}
	}
}

// TestReadDeadlineNotRefreshedAfterWriteFailure 验证写侧在 readPump 启动前失败时，读侧不会被续期覆盖
//
// 场景：writePump 已启动、readPump 尚未启动（Upgrade 在两者之间同步执行 OnConnect），
// OnConnect 内推送消息时底层写失败，writePump 置位 sendClosed 并执行 SetReadDeadline(now) 唤醒读侧。
// 若 readPump 启动时的 refreshReadDeadline 只判断 IsClosing()，会把立即到期覆盖成 now+ReadDeadline，
// 读侧要等满一个读超时才能退出，连接、协程与注册表条目被白白滞留。
//
// 判定标准：ReadDeadline=1s 时，写失败到 OnClose 的时延必须小于 400ms；
// 修复前该时延接近 ReadDeadline。
func TestReadDeadlineNotRefreshedAfterWriteFailure(t *testing.T) {
	const (
		readDeadline = time.Second
		threshold    = 400 * time.Millisecond
	)

	var (
		mu    sync.Mutex
		bcRef *blockingWriteConn
	)
	failedAt := make(chan time.Time, 1)
	closedAt := make(chan time.Time, 1)

	_, url, connsCh, stop := startHubBlockingWriteWithConfig(t,
		wskit.Config{ReadDeadline: readDeadline},
		wskit.Hooks{
			OnConnect: func(c *wskit.Conn, _ *http.Request) {
				var bc *blockingWriteConn
				for i := 0; i < 2000 && bc == nil; i++ {
					mu.Lock()
					bc = bcRef
					mu.Unlock()
					if bc == nil {
						time.Sleep(time.Millisecond)
					}
				}
				if bc == nil {
					t.Errorf("OnConnect 未拿到被拦截的连接")
					return
				}
				bc.armed.Store(true)
				if err := c.SendText("probe"); err != nil {
					t.Errorf("OnConnect 内发送失败：%v", err)
					return
				}
				<-bc.started
				bc.release <- errors.New("forced write failure")
				// 等 writePump 完成「置位 sendClosed + 唤醒读侧」，确保 SetReadDeadline(now) 一定发生在
				// readPump 启动续期之前，否则用例会退化成另一种（安全的）交错顺序
				for i := 0; i < 2000 && !c.IsSendClosed(); i++ {
					time.Sleep(time.Millisecond)
				}
				time.Sleep(10 * time.Millisecond)
				failedAt <- time.Now()
			},
			OnClose: func(*wskit.Conn) { closedAt <- time.Now() },
		})
	defer stop()

	// Accept 时先取出被包装的连接，供 OnConnect 武装写失败
	go func() {
		bc := <-connsCh
		mu.Lock()
		bcRef = bc
		mu.Unlock()
	}()

	ws := dialWS(t, url)
	defer func() { _ = ws.Close() }()

	var t0 time.Time
	select {
	case t0 = <-failedAt:
	case <-time.After(3 * time.Second):
		t.Fatal("等待 OnConnect 内写失败超时")
	}

	select {
	case t1 := <-closedAt:
		latency := t1.Sub(t0)
		t.Logf("写失败 -> OnClose 时延 = %v", latency.Round(time.Millisecond))
		if latency >= threshold {
			t.Fatalf("读侧被 readPump 启动续期覆盖：时延 %v >= 阈值 %v（覆盖后需等满 ReadDeadline %v）",
				latency.Round(time.Millisecond), threshold, readDeadline)
		}
	case <-time.After(readDeadline + 3*time.Second):
		t.Fatal("等待 OnClose 超时：读侧疑似被续期覆盖")
	}
}

// TestFailWriteSnapshotOrdering 验证 failWrite 的时序契约
//
// 覆盖点：
//  1. 写失败后 sendClosed 立即置位，不被阻塞的 OnError 回调拖延；
//  2. OnError 只上报一次，且回调内 IsSendClosed 已为 true；
//  3. OnClose 一定在 OnError 返回之后执行（拆除流程等待 writePump 退出）。
//
// 判定标准：OnError 阻塞 400ms 时，写失败到 IsSendClosed 的观测时延必须小于 200ms；
// 若采用「先回调再置位」的顺序，该时延会被 OnError 的阻塞时长拖到 400ms 以上。
func TestFailWriteSnapshotOrdering(t *testing.T) {
	const (
		onErrorBlock = 400 * time.Millisecond
		threshold    = 200 * time.Millisecond
	)

	var (
		mu    sync.Mutex
		bcRef *blockingWriteConn
	)
	var (
		onErrorCalls     atomic.Int32
		onErrorSawClosed atomic.Bool
	)

	elapsedCh := make(chan time.Duration, 1)
	onErrorReturnedAt := make(chan time.Time, 1)
	closedAt := make(chan time.Time, 1)

	_, url, connsCh, stop := startHubBlockingWriteWithConfig(t,
		wskit.Config{ReadDeadline: time.Second},
		wskit.Hooks{
			OnConnect: func(c *wskit.Conn, _ *http.Request) {
				var bc *blockingWriteConn
				for i := 0; i < 2000 && bc == nil; i++ {
					mu.Lock()
					bc = bcRef
					mu.Unlock()
					if bc == nil {
						time.Sleep(time.Millisecond)
					}
				}
				if bc == nil {
					t.Errorf("OnConnect 未拿到被拦截的连接")
					return
				}
				bc.armed.Store(true)
				if err := c.SendText("probe"); err != nil {
					t.Errorf("OnConnect 内发送失败：%v", err)
					return
				}
				<-bc.started
				start := time.Now()
				bc.release <- errors.New("forced write failure")
				for i := 0; i < 2000 && !c.IsSendClosed(); i++ {
					time.Sleep(time.Millisecond)
				}
				elapsedCh <- time.Since(start)
			},
			OnError: func(c *wskit.Conn, _ error) {
				onErrorCalls.Add(1)
				onErrorSawClosed.Store(c.IsSendClosed())
				time.Sleep(onErrorBlock)
				onErrorReturnedAt <- time.Now()
			},
			OnClose: func(*wskit.Conn) { closedAt <- time.Now() },
		})
	defer stop()

	go func() {
		bc := <-connsCh
		mu.Lock()
		bcRef = bc
		mu.Unlock()
	}()

	ws := dialWS(t, url)
	defer func() { _ = ws.Close() }()

	var elapsed time.Duration
	select {
	case elapsed = <-elapsedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("等待写失败后 sendClosed 置位超时")
	}
	if elapsed >= threshold {
		t.Fatalf("sendClosed 被 OnError 回调拖慢：置位耗时 %v >= %v", elapsed.Round(time.Millisecond), threshold)
	}

	var errReturned time.Time
	select {
	case errReturned = <-onErrorReturnedAt:
	case <-time.After(3 * time.Second):
		t.Fatal("等待 OnError 返回超时")
	}
	if n := onErrorCalls.Load(); n != 1 {
		t.Fatalf("OnError 调用次数 = %d，期望 1", n)
	}
	if !onErrorSawClosed.Load() {
		t.Fatal("OnError 回调时 IsSendClosed 仍为 false，应先置位再回调")
	}

	select {
	case closed := <-closedAt:
		if closed.Before(errReturned) {
			t.Fatalf("OnClose 早于 OnError 返回：OnClose=%v OnError返回=%v", closed, errReturned)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待 OnClose 超时")
	}
}
