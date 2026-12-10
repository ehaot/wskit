package tests

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// ---------------------------------------------------------------- 功能测试 helper

// dialWS 建立一条普通 WebSocket 连接
func dialWS(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	c, _, err := newDialer().Dial(url, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", url, err)
	}
	return c
}

// dialWSQuery 建立带 query 参数的连接，用于 userID / clientType / tab 场景
func dialWSQuery(t *testing.T, url, query string) *websocket.Conn {
	t.Helper()
	c, _, err := newDialer().Dial(url+"?"+query, nil)
	if err != nil {
		t.Fatalf("dial %s?%s: %v", url, query, err)
	}
	return c
}

// waitCond 轮询等待条件成立，超时则让测试失败
func waitCond(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("条件在超时前未成立")
}

// readTextMsg 读取一条文本消息
func readTextMsg(t *testing.T, ws *websocket.Conn) string {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	mt, data, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if mt != websocket.TextMessage {
		t.Fatalf("message type = %d, want text", mt)
	}
	return string(data)
}

// readMsg 读取一条消息并返回类型与内容
func readMsg(t *testing.T, ws *websocket.Conn) (int, []byte) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	mt, data, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return mt, data
}

// expectCloseCode 跳过关闭前的业务消息，断言最终收到的关闭码
func expectCloseCode(t *testing.T, ws *websocket.Conn, want int) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		_, _, err := ws.ReadMessage()
		if err == nil {
			continue
		}
		var ce *websocket.CloseError
		if errors.As(err, &ce) {
			if ce.Code != want {
				t.Fatalf("关闭码 = %d, want %d", ce.Code, want)
			}
			return
		}
		t.Fatalf("读错误 = %v, want 关闭码 %d", err, want)
	}
}

// expectCloseCodeOneOf 跳过关闭前的业务消息，断言关闭码属于给定集合
func expectCloseCodeOneOf(t *testing.T, ws *websocket.Conn, want ...int) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		_, _, err := ws.ReadMessage()
		if err == nil {
			continue
		}
		var ce *websocket.CloseError
		if errors.As(err, &ce) {
			for _, code := range want {
				if ce.Code == code {
					return
				}
			}
			t.Fatalf("关闭码 = %d, want one of %v", ce.Code, want)
		}
		t.Fatalf("读错误 = %v, want 关闭码 %v", err, want)
	}
}

// expectNoMessage 断言在 d 时间内没有新消息
//
// 注意：读超时后 gorilla 连接不可再用，必须在测试末尾调用
func expectNoMessage(t *testing.T, ws *websocket.Conn, d time.Duration) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(d))
	if mt, data, err := ws.ReadMessage(); err == nil {
		t.Fatalf("收到了意外消息 type=%d data=%q", mt, data)
	}
}

// testAuth 从 query "uid" 解析用户
func testAuth(r *http.Request) (string, error) {
	return r.URL.Query().Get("uid"), nil
}

// queryClientType 从 query "client" 解析客户端类型
func queryClientType(r *http.Request) string {
	return r.URL.Query().Get("client")
}

// ---------------------------------------------------------------- 握手与配置

// TestFeatureOnConnAuthnReject 校验 OnConnAuthn 返回错误时握手被 401 拒绝，且连接不会计入 Hub
func TestFeatureOnConnAuthnReject(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: func(*http.Request) (string, error) {
			return "", errors.New("invalid token")
		},
	})
	defer stop()

	_, resp, err := newDialer().Dial(url, nil)
	if err == nil {
		t.Fatal("鉴权失败时不应握手成功")
	}
	if resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %v, want 401", resp)
	}
	if n := hub.Count(); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}

// TestFeatureCheckOriginReject 校验 Upgrader.CheckOrigin 拒绝时握手返回 403
func TestFeatureCheckOriginReject(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
	defer stop()
	hub.Upgrader.CheckOrigin = func(*http.Request) bool { return false }

	_, resp, err := newDialer().Dial(url, nil)
	if err == nil {
		t.Fatal("Origin 校验失败时不应握手成功")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %v, want 403", resp)
	}
}

// TestFeatureConnectAndCloseHooks 校验 OnConnect/OnClose 的触发时机，以及连接元信息与 ConnByID 查询
func TestFeatureConnectAndCloseHooks(t *testing.T) {
	connCh := make(chan *wskit.Conn, 1)
	closeCh := make(chan *wskit.Conn, 1)

	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
		OnConnect: func(c *wskit.Conn, _ *http.Request) {
			select {
			case connCh <- c:
			default:
			}
		},
		OnClose: func(c *wskit.Conn) {
			select {
			case closeCh <- c:
			default:
			}
		},
	})
	hub.SetClientType(queryClientType)

	ws := dialWSQuery(t, url, "uid=u1&client=web")
	defer teardown(stop, []*websocket.Conn{ws})

	var got *wskit.Conn
	select {
	case got = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("OnConnect 未回调")
	}
	if got.UserID() != "u1" || got.ClientType() != "web" {
		t.Fatalf("meta = user:%q client:%q", got.UserID(), got.ClientType())
	}
	if got.ConnID() == "" || got.RemoteAddr() == "" || got.IsSendClosed() {
		t.Fatalf("conn 基本信息异常: id=%q addr=%q closed=%v", got.ConnID(), got.RemoteAddr(), got.IsSendClosed())
	}
	if conn := hub.ConnByID(got.ConnID()); conn == nil || conn != got {
		t.Fatal("ConnByID 未返回同一连接")
	}

	_ = ws.Close()
	select {
	case <-closeCh:
	case <-time.After(3 * time.Second):
		t.Fatal("OnClose 未回调")
	}
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 0 })
}

// ---------------------------------------------------------------- 消息接收

// TestFeatureRawAndBinaryHooks 校验无 route 的文本帧进入 OnMessage、二进制帧进入 OnBinaryMessage，且不误入路由器
func TestFeatureRawAndBinaryHooks(t *testing.T) {
	rawCh := make(chan string, 8)
	binCh := make(chan []byte, 1)
	var routedHits atomic.Int64

	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnMessage: func(_ *wskit.Conn, data []byte) {
			rawCh <- string(data)
		},
		OnBinaryMessage: func(_ *wskit.Conn, data []byte) {
			binCh <- append([]byte(nil), data...)
		},
	})
	hub.Handle("/routed-only", func(*wskit.Context) { routedHits.Add(1) })
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	wants := map[string]bool{"hello": false, `{"a":"b"}`: false, "123": false}
	for _, m := range []string{"hello", `{"a":"b"}`, "123"} {
		if err := ws.WriteMessage(websocket.TextMessage, []byte(m)); err != nil {
			t.Fatalf("write %q: %v", m, err)
		}
	}
	deadline := time.After(3 * time.Second)
	for i := 0; i < len(wants); i++ {
		select {
		case got := <-rawCh:
			if _, ok := wants[got]; !ok {
				t.Fatalf("收到未预期的原始消息 %q", got)
			}
			wants[got] = true
		case <-deadline:
			t.Fatal("原始消息未全部送达 OnMessage")
		}
	}

	binary := []byte{0x01, 0x02, 0xFF}
	if err := ws.WriteMessage(websocket.BinaryMessage, binary); err != nil {
		t.Fatalf("write binary: %v", err)
	}
	select {
	case got := <-binCh:
		if string(got) != string(binary) {
			t.Fatalf("binary = %v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("二进制帧未送达 OnBinaryMessage")
	}
	if n := routedHits.Load(); n != 0 {
		t.Fatalf("原始格式不应进入路由器，命中 %d 次", n)
	}
}

// TestFeatureRouterBindAndGroup 校验路由注册、Group 前缀拼接、Context.Bind 解析与 SendJSON 回包
func TestFeatureRouterBindAndGroup(t *testing.T) {
	var rawHits atomic.Int64
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnMessage: func(*wskit.Conn, []byte) { rawHits.Add(1) },
	})
	hub.Handle("/api/echo", func(c *wskit.Context) {
		var req struct {
			Name string `json:"name"`
		}
		if err := c.Bind(&req); err != nil {
			_ = c.SendText("bind-error")
			return
		}
		if c.Route() != "/api/echo" || len(c.Data()) == 0 {
			_ = c.SendText("ctx-error")
			return
		}
		_ = c.SendJSON(map[string]any{"echo": req.Name})
	})
	hub.Group("/api/v1").Handle("/ping", func(c *wskit.Context) { _ = c.SendText("pong") })

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	body, _ := json.Marshal(map[string]any{"route": "/api/echo", "data": map[string]any{"name": "tom"}})
	if err := ws.WriteMessage(websocket.TextMessage, body); err != nil {
		t.Fatalf("write route: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(readTextMsg(t, ws)), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got["echo"] != "tom" {
		t.Fatalf("resp = %v", got)
	}

	body, _ = json.Marshal(map[string]any{"route": "/api/v1/ping", "data": nil})
	if err := ws.WriteMessage(websocket.TextMessage, body); err != nil {
		t.Fatalf("write group route: %v", err)
	}
	if got := readTextMsg(t, ws); got != "pong" {
		t.Fatalf("group resp = %q", got)
	}
	if n := rawHits.Load(); n != 0 {
		t.Fatalf("路由格式不应进入 OnMessage，收到 %d 条", n)
	}
}

// TestFeatureUnrouted 校验带 route 但未注册的消息回调 OnUnrouted，并原样携带 route 与 data
func TestFeatureUnrouted(t *testing.T) {
	type hit struct {
		route string
		data  json.RawMessage
	}
	ch := make(chan hit, 1)
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnUnrouted: func(_ *wskit.Conn, route string, data json.RawMessage) {
			ch <- hit{route: route, data: data}
		},
	})
	hub.Handle("/known", func(c *wskit.Context) { _ = c.SendText("ok") })

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	body, _ := json.Marshal(map[string]any{"route": "/unknown", "data": map[string]any{"x": 1}})
	if err := ws.WriteMessage(websocket.TextMessage, body); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case got := <-ch:
		if got.route != "/unknown" {
			t.Fatalf("route = %q", got.route)
		}
		var v map[string]any
		if err := json.Unmarshal(got.data, &v); err != nil || v["x"] != float64(1) {
			t.Fatalf("data = %s, err = %v", got.data, err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnUnrouted 未回调")
	}
}

// TestFeatureAppHeartbeat 校验应用层文本 "PING" 被拦截并回 "PONG"（不进入 OnMessage），二进制 "PING" 则不拦截
func TestFeatureAppHeartbeat(t *testing.T) {
	rawCh := make(chan string, 1)
	binCh := make(chan string, 1)
	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnMessage: func(_ *wskit.Conn, data []byte) { rawCh <- string(data) },
		OnBinaryMessage: func(_ *wskit.Conn, data []byte) {
			binCh <- string(data)
		},
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	if err := ws.WriteMessage(websocket.TextMessage, []byte("PING")); err != nil {
		t.Fatalf("write PING: %v", err)
	}
	if got := readTextMsg(t, ws); got != "PONG" {
		t.Fatalf("got %q, want PONG", got)
	}
	select {
	case m := <-rawCh:
		t.Fatalf("PING 不应进入 OnMessage，收到 %q", m)
	case <-time.After(200 * time.Millisecond):
	}

	// 二进制 "PING" 不拦截，交给 OnBinaryMessage
	if err := ws.WriteMessage(websocket.BinaryMessage, []byte("PING")); err != nil {
		t.Fatalf("write binary PING: %v", err)
	}
	select {
	case m := <-binCh:
		if m != "PING" {
			t.Fatalf("binary = %q", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("二进制 PING 未送达 OnBinaryMessage")
	}
}

// ---------------------------------------------------------------- 连接管理

// TestFeatureConnKV 校验连接级自定义数据的 Set/Get/Del 读写与删除语义
func TestFeatureConnKV(t *testing.T) {
	connCh := make(chan *wskit.Conn, 1)
	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) { connCh <- c },
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	var c *wskit.Conn
	select {
	case c = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("未获取到连接")
	}
	c.Set("k", 42)
	if v, ok := c.Get("k"); !ok || v.(int) != 42 {
		t.Fatalf("Get = %v, %v", v, ok)
	}
	c.Del("k")
	if _, ok := c.Get("k"); ok {
		t.Fatal("Del 后仍能读取")
	}
}

// TestFeatureConnSendFormats 覆盖连接级发送 API 的三种消息格式
func TestFeatureConnSendFormats(t *testing.T) {
	connCh := make(chan *wskit.Conn, 1)
	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) { connCh <- c },
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	var c *wskit.Conn
	select {
	case c = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("未获取到连接")
	}

	// 文本
	if err := c.SendText("hello"); err != nil {
		t.Fatalf("SendText: %v", err)
	}
	if mt, data := readMsg(t, ws); mt != websocket.TextMessage || string(data) != "hello" {
		t.Fatalf("文本消息 = type:%d data:%q", mt, data)
	}

	// 二进制
	bin := []byte{0x00, 0x01, 0xFF}
	if err := c.SendBinary(bin); err != nil {
		t.Fatalf("SendBinary: %v", err)
	}
	if mt, data := readMsg(t, ws); mt != websocket.BinaryMessage || string(data) != string(bin) {
		t.Fatalf("二进制消息 = type:%d data:%v", mt, data)
	}

	// JSON（文本帧承载）
	if err := c.SendJSON(map[string]string{"k": "v"}); err != nil {
		t.Fatalf("SendJSON: %v", err)
	}
	mt, data := readMsg(t, ws)
	if mt != websocket.TextMessage {
		t.Fatalf("JSON 消息类型 = %d", mt)
	}
	var got map[string]string
	if err := json.Unmarshal(data, &got); err != nil || got["k"] != "v" {
		t.Fatalf("JSON = %s, err = %v", data, err)
	}

	// Send(Message) 直发
	if err := c.Send(wskit.Text("plain")); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if mt, data := readMsg(t, ws); mt != websocket.TextMessage || string(data) != "plain" {
		t.Fatalf("Send 消息 = type:%d data:%q", mt, data)
	}
}

// TestFeatureRemove 校验 Hub.Remove 主动移除连接（关闭码 4001），目标不存在时返回 ErrConnNotFound
func TestFeatureRemove(t *testing.T) {
	connCh := make(chan *wskit.Conn, 1)
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) { connCh <- c },
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	var c *wskit.Conn
	select {
	case c = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("未获取到连接")
	}

	if err := hub.Remove(c.ConnID()); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	expectCloseCode(t, ws, wskit.CloseCodeRemoved)

	if err := hub.Remove("missing"); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("Remove missing err = %v", err)
	}
}

// TestFeatureHubCloseAndIdempotent 校验 Hub.Close 关闭全部连接（1001）、关闭后拒绝新连接，且重复调用幂等
func TestFeatureHubCloseAndIdempotent(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
	defer stop()
	ws := dialWS(t, url)
	defer closeAll([]*websocket.Conn{ws})

	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })

	if err := hub.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	expectCloseCode(t, ws, websocket.CloseGoingAway)
	if n := hub.Count(); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
	if err := hub.Close(context.Background()); err != nil {
		t.Fatalf("重复 Close: %v", err)
	}
	if _, _, err := newDialer().Dial(url, nil); err == nil {
		t.Fatal("Hub 关闭后仍可建连")
	}
}

// TestFeatureSendAfterClose 校验优雅关闭排空完成后 Send 返回 ErrConnClosed，且客户端收到预期关闭码
func TestFeatureSendAfterClose(t *testing.T) {
	connCh := make(chan *wskit.Conn, 1)
	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) { connCh <- c },
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	var c *wskit.Conn
	select {
	case c = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("未获取到连接")
	}

	c.CloseWithCode(wskit.CloseCodeRemoved, "bye")
	// 排空期间 Send 仍被允许，关闭帧写出后才返回 ErrConnClosed
	expectCloseCode(t, ws, wskit.CloseCodeRemoved)
	if err := c.Send(wskit.Text("x")); !errors.Is(err, wskit.ErrConnClosed) {
		t.Fatalf("Send err = %v, want ErrConnClosed", err)
	}
}

// TestFeatureGracefulDrainReply 校验优雅关闭排空 jobs 期间 handler 仍可回包，且回包先于关闭帧到达客户端
func TestFeatureGracefulDrainReply(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	connCh := make(chan *wskit.Conn, 1)

	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) { connCh <- c },
		OnMessage: func(c *wskit.Conn, _ []byte) {
			started <- struct{}{}
			<-release
			_ = c.SendText("reply") // 排空 jobs 期间发送应被接受
		},
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	c := <-connCh
	if err := ws.WriteMessage(websocket.TextMessage, []byte("trigger")); err != nil {
		t.Fatalf("write trigger: %v", err)
	}
	<-started

	c.CloseWithCode(wskit.CloseCodeRemoved, "bye")
	close(release)

	// 先收到 handler 的回包，再收到关闭帧
	if mt, data := readMsg(t, ws); mt != websocket.TextMessage || string(data) != "reply" {
		t.Fatalf("回包 = type:%d data:%q, want text reply", mt, data)
	}
	expectCloseCode(t, ws, wskit.CloseCodeRemoved)
}

// TestFeatureIsClosingDuringDrain 校验优雅关闭排空 jobs 期间 IsClosing 为 true、IsSendClosed 仍为 false，
// 关闭帧送达后 IsSendClosed 才变为 true
func TestFeatureIsClosingDuringDrain(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	connCh := make(chan *wskit.Conn, 1)

	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) { connCh <- c },
		OnMessage: func(*wskit.Conn, []byte) {
			started <- struct{}{}
			<-release
		},
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	c := <-connCh
	if c.IsClosing() || c.IsSendClosed() {
		t.Fatalf("新连接 IsClosing=%v IsSendClosed=%v, want false false", c.IsClosing(), c.IsSendClosed())
	}

	if err := ws.WriteMessage(websocket.TextMessage, []byte("trigger")); err != nil {
		t.Fatalf("write trigger: %v", err)
	}
	<-started

	c.CloseWithCode(wskit.CloseCodeRemoved, "bye")

	// handler 仍阻塞，关闭流程处于排空 jobs 阶段
	if !c.IsClosing() {
		t.Fatal("关闭发起后 IsClosing 应为 true")
	}
	if c.IsSendClosed() {
		t.Fatal("排空 jobs 期间 IsSendClosed 应为 false")
	}
	if err := c.SendText("drain-reply"); err != nil {
		t.Fatalf("排空期间 SendText 应成功, got %v", err)
	}

	close(release)
	expectCloseCode(t, ws, wskit.CloseCodeRemoved)

	if !c.IsSendClosed() {
		t.Fatal("关闭帧送达后 IsSendClosed 应为 true")
	}
	if !c.IsClosing() {
		t.Fatal("关闭流程中 IsClosing 应保持 true")
	}
}

// TestFeatureCloseTimeout 校验 jobs 排空超过 CloseTimeout 时降级为强制关闭，客户端仍能及时收到关闭码
func TestFeatureCloseTimeout(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	connCh := make(chan *wskit.Conn, 1)

	_, url, stop := startHub(t, wskit.Config{
		ReadDeadline: 10 * time.Second,
		CloseTimeout: 100 * time.Millisecond,
	}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) { connCh <- c },
		OnMessage: func(*wskit.Conn, []byte) {
			started <- struct{}{}
			<-release
		},
	})
	ws := dialWS(t, url)
	defer func() {
		close(release)
		teardown(stop, []*websocket.Conn{ws})
	}()

	c := <-connCh
	if err := ws.WriteMessage(websocket.TextMessage, []byte("hold")); err != nil {
		t.Fatalf("write hold: %v", err)
	}
	<-started

	start := time.Now()
	c.CloseWithCode(wskit.CloseCodeRemoved, "bye")
	expectCloseCode(t, ws, wskit.CloseCodeRemoved)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("关闭耗时 = %v, want < 2s", elapsed)
	}
}

// TestFeatureOnConnectClose 校验 OnConnect 内发起关闭时连接能立即拆除，不被启动阶段的读 deadline 拖住
func TestFeatureOnConnectClose(t *testing.T) {
	_, url, stop := startHub(t, wskit.Config{ReadDeadline: 60 * time.Second}, wskit.Hooks{
		OnConnect: func(c *wskit.Conn, _ *http.Request) {
			c.CloseWithCode(wskit.CloseCodeRemoved, "early")
		},
	})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	expectCloseCode(t, ws, wskit.CloseCodeRemoved)
}

// ---------------------------------------------------------------- 多端与多 tab

// TestFeatureMultiTab 校验开启多 tab 后同一用户同一端可按不同 TabID 并存多条连接，并能按用户/端查询
func TestFeatureMultiTab(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)
	hub.SetMultiTab("web")

	c1 := dialWSQuery(t, url, "uid=u1&client=web&tab=1")
	c2 := dialWSQuery(t, url, "uid=u1&client=web&tab=2")
	defer teardown(stop, []*websocket.Conn{c1, c2})

	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 2 })
	if got := hub.ConnsByUserClient("u1", "web"); len(got) != 2 {
		t.Fatalf("ConnsByUserClient = %d, want 2", len(got))
	}
	if got := hub.ConnsByUser("u1"); len(got) != 2 {
		t.Fatalf("ConnsByUser = %d, want 2", len(got))
	}
	if c := hub.ConnByUserClient("u1", "web"); c == nil || c.TabID() == "" {
		t.Fatalf("ConnByUserClient = %v", c)
	}
}

// TestFeatureCustomTabID 验证 SetTabID 自定义解析（默认读 query，这里改为读请求头）
func TestFeatureCustomTabID(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)
	hub.SetMultiTab("web")
	hub.SetTabID(func(r *http.Request) string { return r.Header.Get("X-Tab-ID") })

	d := newDialer()
	dial := func(tab string) *websocket.Conn {
		c, _, err := d.Dial(url+"?uid=u1&client=web", http.Header{"X-Tab-Id": []string{tab}})
		if err != nil {
			t.Fatalf("dial tab %s: %v", tab, err)
		}
		return c
	}
	c1 := dial("h1")
	c2 := dial("h2")
	defer teardown(stop, []*websocket.Conn{c1, c2})

	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 2 })
	tabs := make(map[string]bool)
	for _, c := range hub.ConnsByUserClient("u1", "web") {
		tabs[c.TabID()] = true
	}
	if !tabs["h1"] || !tabs["h2"] {
		t.Fatalf("TabID = %v, want h1/h2", tabs)
	}
}

// TestFeatureDefaultTabIDAndNilSetters 校验默认 tabID 解析规则（query 的 tab 优先、请求头 X-Tab-ID 兜底），
// 以及 SetClientType/SetTabID/SetMultiTab/SetRegistry/SetForwarder 传入 nil 或空值时不覆盖已有配置
func TestFeatureDefaultTabIDAndNilSetters(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	defer stop()

	hub.SetClientType(queryClientType)
	hub.SetClientType(nil) // 应被忽略，仍按 query 解析客户端类型
	hub.SetTabID(nil)      // 应被忽略，仍使用默认 query/请求头解析
	hub.SetMultiTab("web", "")
	hub.SetRegistry(nil)  // 应被忽略，仍使用本地注册表
	hub.SetForwarder(nil) // 应被忽略，仍使用 noop 转发器

	d := newDialer()
	dial := func(query, tab string) *websocket.Conn {
		h := http.Header{}
		if tab != "" {
			h.Set("X-Tab-ID", tab)
		}
		c, _, err := d.Dial(url+"?"+query, h)
		if err != nil {
			t.Fatalf("dial %s (tab=%s): %v", query, tab, err)
		}
		return c
	}
	c1 := dial("uid=u1&client=web", "h1")
	c2 := dial("uid=u1&client=web", "h2")
	c3 := dial("uid=u1&client=web&tab=q1", "h3")
	defer teardown(stop, []*websocket.Conn{c1, c2, c3})

	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 3 })

	// 客户端类型应来自 query（说明 SetClientType(nil) 未生效）
	conns := hub.ConnsByUserClient("u1", "web")
	if len(conns) != 3 {
		t.Fatalf("ConnsByUserClient = %d, want 3", len(conns))
	}
	tabs := make(map[string]bool, 3)
	for _, c := range conns {
		if c.ClientType() != "web" {
			t.Fatalf("ClientType = %q, want web", c.ClientType())
		}
		tabs[c.TabID()] = true
	}
	// h1/h2 来自请求头兜底；q1 来自 query，且 query 优先于请求头 h3
	if !tabs["h1"] || !tabs["h2"] || !tabs["q1"] || tabs["h3"] {
		t.Fatalf("TabID 集合 = %v, want h1/h2/q1", tabs)
	}

	// SetRegistry(nil) 未被采纳时这里会走远端分支而失败
	if err := hub.SendUser("u1", wskit.Text("m")); err != nil {
		t.Fatalf("SendUser: %v", err)
	}
	// SetForwarder(nil) 未被采纳时这里会对 nil 转发器调用 Broadcast 而 panic
	if err := hub.SendAll(wskit.Text("all")); err != nil {
		t.Fatalf("SendAll: %v", err)
	}
	for name, ws := range map[string]*websocket.Conn{"c1": c1, "c2": c2, "c3": c3} {
		if got := readTextMsg(t, ws); got != "m" {
			t.Fatalf("%s 首条消息 = %q", name, got)
		}
		if got := readTextMsg(t, ws); got != "all" {
			t.Fatalf("%s 第二条消息 = %q", name, got)
		}
	}
}

// TestFeatureMultiTabSendAllConns 校验多 tab 下 SendUserClient 会把消息投递给同用户同端的全部连接
func TestFeatureMultiTabSendAllConns(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)
	hub.SetMultiTab("web")

	c1 := dialWSQuery(t, url, "uid=u1&client=web&tab=1")
	c2 := dialWSQuery(t, url, "uid=u1&client=web&tab=2")
	defer teardown(stop, []*websocket.Conn{c1, c2})

	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 2 })

	if err := hub.SendUserClient("u1", "web", wskit.Text("all-tabs")); err != nil {
		t.Fatalf("SendUserClient: %v", err)
	}
	for name, ws := range map[string]*websocket.Conn{"c1": c1, "c2": c2} {
		if got := readTextMsg(t, ws); got != "all-tabs" {
			t.Fatalf("%s = %q", name, got)
		}
	}
}

// TestFeatureSingleConnEviction 校验未开启多 tab 时，同用户同端的新连接会顶替旧连接（关闭码 4000）
func TestFeatureSingleConnEviction(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)

	d1 := dialWSQuery(t, url, "uid=u1&client=web")
	d2 := dialWSQuery(t, url, "uid=u1&client=web")
	defer teardown(stop, []*websocket.Conn{d1, d2})

	expectCloseCode(t, d1, wskit.CloseCodeReplaced)
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })
}

// TestFeatureReplacedFlushNotice 校验顶替时旧连接已入队的消息会先送达，随后收到带下线原因的 4000 关闭帧
func TestFeatureReplacedFlushNotice(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)

	d1 := dialWSQuery(t, url, "uid=u1&client=web")
	defer teardown(stop, []*websocket.Conn{d1})

	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })

	old := hub.ConnByUserClient("u1", "web")
	if old == nil {
		t.Fatal("未找到旧连接")
	}
	// 顶替前已入队的消息应被 closeFlush 送出
	if err := old.SendText("notice"); err != nil {
		t.Fatalf("SendText: %v", err)
	}

	d2 := dialWSQuery(t, url, "uid=u1&client=web")
	defer func() { _ = d2.Close() }()

	// 旧连接先收到已入队消息
	if mt, data := readMsg(t, d1); mt != websocket.TextMessage || string(data) != "notice" {
		t.Fatalf("旧连接先收到 = type:%d data:%q, want text notice", mt, data)
	}

	// 再收到 4000 及下线原因
	_, _, err := d1.ReadMessage()
	var closeErr *websocket.CloseError
	if !errors.As(err, &closeErr) {
		t.Fatalf("期望关闭帧, got err = %v", err)
	}
	if closeErr.Code != wskit.CloseCodeReplaced {
		t.Fatalf("关闭码 = %d, want %d", closeErr.Code, wskit.CloseCodeReplaced)
	}
	if closeErr.Text != "replaced by a newer connection" {
		t.Fatalf("关闭原因 = %q, want 顶替提示", closeErr.Text)
	}

	// 顶替后旧连接不再接受发送
	if err := old.Send(wskit.Text("late")); !errors.Is(err, wskit.ErrConnClosed) {
		t.Fatalf("顶替后 Send err = %v, want ErrConnClosed", err)
	}
}

// ---------------------------------------------------------------- 发送 API

// TestFeatureSendAPIs 校验 SendUser/SendUserClient/SendConn/SendMultiConn/SendMultiUser/SendFilter/SendAll 的投递范围
func TestFeatureSendAPIs(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
	})
	hub.SetClientType(queryClientType)

	u1web := dialWSQuery(t, url, "uid=u1&client=web")
	u1app := dialWSQuery(t, url, "uid=u1&client=app")
	u2web := dialWSQuery(t, url, "uid=u2&client=web")
	defer teardown(stop, []*websocket.Conn{u1web, u1app, u2web})

	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 3 })
	u1appID := hub.ConnByUserClient("u1", "app").ConnID()
	u2webID := hub.ConnByUserClient("u2", "web").ConnID()

	// 1. SendUser：u1 的两端都收到
	if err := hub.SendUser("u1", wskit.Text("m1")); err != nil {
		t.Fatalf("SendUser: %v", err)
	}
	if got := readTextMsg(t, u1web); got != "m1" {
		t.Fatalf("u1web = %q", got)
	}
	if got := readTextMsg(t, u1app); got != "m1" {
		t.Fatalf("u1app = %q", got)
	}

	// 2. SendUserClient：只有 u1/web 收到
	if err := hub.SendUserClient("u1", "web", wskit.Text("m2")); err != nil {
		t.Fatalf("SendUserClient: %v", err)
	}
	if got := readTextMsg(t, u1web); got != "m2" {
		t.Fatalf("u1web = %q", got)
	}

	// 3. SendConn：只有 u2/web 收到
	if err := hub.SendConn(u2webID, wskit.Text("m3")); err != nil {
		t.Fatalf("SendConn: %v", err)
	}
	if got := readTextMsg(t, u2web); got != "m3" {
		t.Fatalf("u2web = %q", got)
	}

	// 4. SendMultiConn：u1/app 与 u2/web 收到
	if err := hub.SendMultiConn([]string{u1appID, u2webID}, wskit.Text("m4")); err != nil {
		t.Fatalf("SendMultiConn: %v", err)
	}
	if got := readTextMsg(t, u1app); got != "m4" {
		t.Fatalf("u1app = %q", got)
	}
	if got := readTextMsg(t, u2web); got != "m4" {
		t.Fatalf("u2web = %q", got)
	}

	// 5. SendMultiUser：u1、u2 全部收到
	if err := hub.SendMultiUser([]string{"u1", "u2"}, wskit.Text("m5")); err != nil {
		t.Fatalf("SendMultiUser: %v", err)
	}
	for name, ws := range map[string]*websocket.Conn{"u1web": u1web, "u1app": u1app, "u2web": u2web} {
		if got := readTextMsg(t, ws); got != "m5" {
			t.Fatalf("%s = %q", name, got)
		}
	}

	// 6. SendFilter：只有 app 端收到
	if err := hub.SendFilter(wskit.Text("m6"), func(c *wskit.Conn) bool {
		return c.ClientType() == "app"
	}); err != nil {
		t.Fatalf("SendFilter: %v", err)
	}
	if got := readTextMsg(t, u1app); got != "m6" {
		t.Fatalf("u1app = %q", got)
	}

	// 7. SendAll：全部收到
	if err := hub.SendAll(wskit.Text("m7")); err != nil {
		t.Fatalf("SendAll: %v", err)
	}
	for name, ws := range map[string]*websocket.Conn{"u1web": u1web, "u1app": u1app, "u2web": u2web} {
		if got := readTextMsg(t, ws); got != "m7" {
			t.Fatalf("%s = %q", name, got)
		}
	}

	// 末尾做反向校验：各连接都不应再有多余消息
	expectNoMessage(t, u1web, 150*time.Millisecond)
	expectNoMessage(t, u1app, 150*time.Millisecond)
	expectNoMessage(t, u2web, 150*time.Millisecond)
}

// TestFeatureSendNotFound 校验各发送 API 在目标不存在时返回 ErrConnNotFound
func TestFeatureSendNotFound(t *testing.T) {
	hub, _, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
	defer stop()

	if err := hub.SendConn("missing", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendConn err = %v", err)
	}
	if err := hub.SendUser("nobody", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendUser err = %v", err)
	}
	if err := hub.SendUserClient("nobody", "web", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendUserClient err = %v", err)
	}
	if err := hub.SendMultiConn([]string{"missing"}, wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendMultiConn err = %v", err)
	}
}

// ---------------------------------------------------------------- 保护机制

// TestFeatureSlowConsumer 校验 handler 队列积压超限时按慢消费者（关闭码 4003）断开连接
func TestFeatureSlowConsumer(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	_, url, stop := startHub(t, wskit.Config{
		ReadDeadline:       10 * time.Second,
		HandlerConcurrency: 1,
		HandlerQueueSize:   1,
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
		close(release)
		teardown(stop, []*websocket.Conn{ws})
	}()

	// 第一条占住唯一 worker
	if err := ws.WriteMessage(websocket.TextMessage, []byte("busy")); err != nil {
		t.Fatalf("write busy: %v", err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("handler 未被调度")
	}
	// 第二条填满队列，第三条触发慢消费者保护
	_ = ws.WriteMessage(websocket.TextMessage, []byte("queued"))
	_ = ws.WriteMessage(websocket.TextMessage, []byte("overflow"))

	// 慢消费者走强制关闭：关闭帧立即写出，客户端应稳定收到 4003
	expectCloseCode(t, ws, wskit.CloseCodeSlowConsumer)
}

// TestFeatureReadLimit 校验单条消息超过 ReadLimit 时连接以 1009（消息过大）关闭
func TestFeatureReadLimit(t *testing.T) {
	_, url, stop := startHub(t, wskit.Config{
		ReadDeadline: 10 * time.Second,
		ReadLimit:    16,
	}, wskit.Hooks{})
	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	if err := ws.WriteMessage(websocket.TextMessage, []byte("0123456789abcdef-0123456789abcdef")); err != nil {
		t.Fatalf("write: %v", err)
	}
	expectCloseCode(t, ws, websocket.CloseMessageTooBig)
}

// TestFeatureHandlerConcurrency 校验同一连接的多条消息可按 HandlerConcurrency 配置并发处理
func TestFeatureHandlerConcurrency(t *testing.T) {
	const n = 4
	hub, url, stop := startHub(t, wskit.Config{
		ReadDeadline:       10 * time.Second,
		HandlerConcurrency: n,
	}, wskit.Hooks{})

	var started sync.WaitGroup
	started.Add(n)
	release := make(chan struct{})
	var handled sync.WaitGroup
	handled.Add(n)
	hub.Handle("/work", func(*wskit.Context) {
		started.Done()
		<-release
		handled.Done()
	})

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	for i := 0; i < n; i++ {
		body, _ := json.Marshal(map[string]any{"route": "/work", "data": i})
		if err := ws.WriteMessage(websocket.TextMessage, body); err != nil {
			t.Fatalf("write: %v", err)
		}
	}

	done := make(chan struct{})
	go func() {
		started.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("同一连接的 handler 未并发执行")
	}
	close(release)
	handled.Wait()
}

// TestFeatureHandlerPanicRecovered 校验 handler 中的 panic 被捕获后，连接仍能继续处理后续消息
func TestFeatureHandlerPanicRecovered(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{
		ReadDeadline:       10 * time.Second,
		HandlerConcurrency: 2,
	}, wskit.Hooks{})
	hub.Handle("/boom", func(*wskit.Context) { panic("boom") })
	hub.Handle("/ok", func(c *wskit.Context) { _ = c.SendText("ok") })

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	for _, route := range []string{"/boom", "/ok"} {
		body, _ := json.Marshal(map[string]any{"route": route, "data": nil})
		if err := ws.WriteMessage(websocket.TextMessage, body); err != nil {
			t.Fatalf("write %s: %v", route, err)
		}
	}
	if got := readTextMsg(t, ws); got != "ok" {
		t.Fatalf("panic 后连接不可用，resp = %q", got)
	}
}
