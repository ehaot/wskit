package tests

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
)

// 本文件验证 OnSendAborted 的行为：写失败上报、队列残留上报、
// 优雅关闭不误报、回调内禁止 Send、回调 panic 兜底

// abortEvent 记录一次 OnSendAborted 回调内容
type abortEvent struct {
	failed  *wskit.Message
	dropped []wskit.Message
	cause   error
}

// waitAbort 在超时前等待一次 OnSendAborted 回调
func waitAbort(t *testing.T, ch <-chan abortEvent, d time.Duration) abortEvent {
	t.Helper()
	select {
	case ev := <-ch:
		return ev
	case <-time.After(d):
		t.Fatal("等待 OnSendAborted 超时")
		return abortEvent{}
	}
}

// waitConnCount 等待连接池中的连接数达到期望值
func waitConnCount(t *testing.T, hub *wskit.Hub, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if hub.Count() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("连接数未达到 %d，当前 %d", want, hub.Count())
}

// blockingWriteConn 在 armed 为 true 时拦截服务端首次 Write：
// 通知测试写已开始，并等待测试决定返回成功还是错误
type blockingWriteConn struct {
	net.Conn
	armed   atomic.Bool
	started chan struct{}
	release chan error
	once    sync.Once
}

func (c *blockingWriteConn) Write(p []byte) (int, error) {
	if !c.armed.Load() {
		return c.Conn.Write(p)
	}
	c.once.Do(func() { close(c.started) })
	err := <-c.release
	c.armed.Store(false)
	if err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

// blockingListener 包装监听器，把每条连接替换为可控写失败的 net.Conn
type blockingListener struct {
	net.Listener
	conns chan *blockingWriteConn
}

func (l *blockingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	bc := &blockingWriteConn{
		Conn:    c,
		started: make(chan struct{}),
		release: make(chan error, 1),
	}
	l.conns <- bc
	return bc, nil
}

// startHubBlockingWrite 启动一个可控制服务端写结果的 Hub 服务
func startHubBlockingWrite(t *testing.T, hooks wskit.Hooks) (*wskit.Hub, string, chan *blockingWriteConn, func()) {
	t.Helper()
	return startHubBlockingWriteWithConfig(t, wskit.Config{}, hooks)
}

// startHubBlockingWriteWithConfig 同上，额外允许指定 Hub 配置（如缩短 ReadDeadline）
func startHubBlockingWriteWithConfig(t *testing.T, cfg wskit.Config, hooks wskit.Hooks) (*wskit.Hub, string, chan *blockingWriteConn, func()) {
	t.Helper()
	hub := wskit.NewWithConfig(cfg)
	hub.SetHooks(hooks)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听失败: %v", err)
	}
	bl := &blockingListener{Listener: ln, conns: make(chan *blockingWriteConn, 1)}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	})}
	go func() { _ = srv.Serve(bl) }()

	return hub, "ws://" + ln.Addr().String(), bl.conns, func() {
		_ = srv.Close()
		_ = hub.Close(context.Background())
	}
}

// blockFirstWrite 建立连接、武装写拦截并发送首条消息，返回被拦截的连接
func blockFirstWrite(t *testing.T, hub *wskit.Hub, conns chan *blockingWriteConn) *blockingWriteConn {
	t.Helper()
	waitConnCount(t, hub, 1)
	bc := <-conns

	c := hub.Conns()[0]
	bc.armed.Store(true)
	if err := c.SendText("failed"); err != nil {
		t.Fatalf("发送首条消息失败: %v", err)
	}
	select {
	case <-bc.started:
	case <-time.After(2 * time.Second):
		t.Fatal("等待服务端写阻塞超时")
	}
	return bc
}

// TestFeatureSendAbortedReportsFailedAndQueued 校验写失败消息与队列残留按顺序上报
func TestFeatureSendAbortedReportsFailedAndQueued(t *testing.T) {
	aborted := make(chan abortEvent, 1)
	hub, url, conns, stop := startHubBlockingWrite(t, wskit.Hooks{
		OnSendAborted: func(_ *wskit.Conn, failed *wskit.Message, dropped []wskit.Message, cause error) {
			aborted <- abortEvent{failed: failed, dropped: dropped, cause: cause}
		},
	})
	defer stop()

	ws := dialWS(t, url)
	defer func() { _ = ws.Close() }()
	bc := blockFirstWrite(t, hub, conns)

	c := hub.Conns()[0]
	for _, s := range []string{"q1", "q2"} {
		if err := c.SendText(s); err != nil {
			t.Fatalf("发送队列消息失败: %v", err)
		}
	}
	bc.release <- errors.New("forced write failure")

	ev := waitAbort(t, aborted, 3*time.Second)
	if ev.failed == nil || string(ev.failed.Data) != "failed" {
		t.Fatalf("failed = %v", ev.failed)
	}
	if ev.cause == nil {
		t.Fatal("写失败原因未上报")
	}
	if len(ev.dropped) != 2 {
		t.Fatalf("队列残留消息数 = %d, want 2", len(ev.dropped))
	}
	if string(ev.dropped[0].Data) != "q1" || string(ev.dropped[1].Data) != "q2" {
		t.Fatalf("dropped 顺序错误: %q, %q", ev.dropped[0].Data, ev.dropped[1].Data)
	}
}

// TestFeatureSendAbortedNotCalledOnGracefulClose 校验正常关闭不触发 OnSendAborted
func TestFeatureSendAbortedNotCalledOnGracefulClose(t *testing.T) {
	aborted := make(chan struct{}, 1)
	hub, url, stop := startHub(t, wskit.Config{}, wskit.Hooks{
		OnSendAborted: func(_ *wskit.Conn, _ *wskit.Message, _ []wskit.Message, _ error) {
			aborted <- struct{}{}
		},
	})

	ws := dialWS(t, url)
	waitConnCount(t, hub, 1)

	c := hub.Conns()[0]
	if err := c.SendText("hello"); err != nil {
		t.Fatalf("发送消息失败: %v", err)
	}
	_ = ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, data, err := ws.ReadMessage(); err != nil || string(data) != "hello" {
		t.Fatalf("读取消息失败: data=%q err=%v", data, err)
	}

	stop()
	_ = ws.Close()

	select {
	case <-aborted:
		t.Fatal("优雅关闭不应触发 OnSendAborted")
	case <-time.After(300 * time.Millisecond):
	}
}

// TestFeatureSendAbortedCallbackPanicAndSend 校验回调内 Send 返回 ErrConnClosed 且 panic 被兜底
func TestFeatureSendAbortedCallbackPanicAndSend(t *testing.T) {
	errCh := make(chan error, 4)
	sendErr := make(chan error, 1)
	hub, url, conns, stop := startHubBlockingWrite(t, wskit.Hooks{
		OnError: func(_ *wskit.Conn, err error) {
			select {
			case errCh <- err:
			default:
			}
		},
		OnSendAborted: func(c *wskit.Conn, _ *wskit.Message, _ []wskit.Message, _ error) {
			sendErr <- c.SendText("retry")
			panic("boom")
		},
	})
	defer stop()

	ws := dialWS(t, url)
	defer func() { _ = ws.Close() }()
	bc := blockFirstWrite(t, hub, conns)
	bc.release <- errors.New("forced write failure")

	select {
	case err := <-sendErr:
		if !errors.Is(err, wskit.ErrConnClosed) {
			t.Fatalf("回调内 Send 返回 %v, want ErrConnClosed", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待回调内 Send 结果超时")
	}

	// OnError 可能先收到写失败错误，需要等到 panic 兜底上报的那一条
	deadline := time.After(3 * time.Second)
	for {
		select {
		case err := <-errCh:
			if strings.Contains(err.Error(), "OnSendAborted") {
				return
			}
		case <-deadline:
			t.Fatal("等待 OnError 上报 OnSendAborted panic 超时")
		}
	}
}

// TestFeatureSendAbortedNilHook 校验未注册回调时写失败关闭不会 panic
func TestFeatureSendAbortedNilHook(t *testing.T) {
	hub, url, conns, stop := startHubBlockingWrite(t, wskit.Hooks{})
	defer stop()

	ws := dialWS(t, url)
	defer func() { _ = ws.Close() }()
	bc := blockFirstWrite(t, hub, conns)
	bc.release <- errors.New("forced write failure")

	// 连接最终应被拆除，且进程不 panic
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if hub.Count() == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("写失败后连接未被拆除，当前连接数 = %d", hub.Count())
}
