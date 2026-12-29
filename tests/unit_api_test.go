package tests

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// 本文件是纯逻辑/轻量单元测试：消息构造、ConnMeta、错误码、连接访问器、
// 关闭码截断、路由上下文与路由覆盖

// TestUnitMessageConstructors 校验 Text/TextRaw/Binary/JSON 的消息类型与内容、TextRaw 零拷贝、以及不可序列化值的错误
func TestUnitMessageConstructors(t *testing.T) {
	m := wskit.Text("hi")
	if m.Type != websocket.TextMessage || string(m.Data) != "hi" {
		t.Fatalf("Text = %+v", m)
	}

	raw := []byte("raw")
	m = wskit.TextRaw(raw)
	if m.Type != websocket.TextMessage || string(m.Data) != "raw" {
		t.Fatalf("TextRaw = %+v", m)
	}
	if len(m.Data) == 0 || &m.Data[0] != &raw[0] {
		t.Fatal("TextRaw 应直接引用传入的字节切片")
	}

	bin := []byte{0x00, 0x01, 0xFF}
	m = wskit.Binary(bin)
	if m.Type != websocket.BinaryMessage || string(m.Data) != string(bin) {
		t.Fatalf("Binary = %+v", m)
	}

	jm, err := wskit.JSON(map[string]int{"n": 1})
	if err != nil {
		t.Fatalf("JSON: %v", err)
	}
	if jm.Type != websocket.TextMessage {
		t.Fatalf("JSON 消息类型 = %d", jm.Type)
	}
	var got map[string]int
	if err := json.Unmarshal(jm.Data, &got); err != nil || got["n"] != 1 {
		t.Fatalf("JSON 内容 = %s, err = %v", jm.Data, err)
	}

	if _, err := wskit.JSON(make(chan int)); err == nil {
		t.Fatal("不可序列化的值应返回错误")
	}
}

// TestUnitConnMetaSlotKey 校验 ConnMeta.SlotKey 在单 tab 与多 tab 下的槽位键生成规则
func TestUnitConnMetaSlotKey(t *testing.T) {
	base := wskit.ConnMeta{ClientType: "web"}
	if got := base.SlotKey(); got != "web" {
		t.Fatalf("无 tab 时 SlotKey = %q", got)
	}

	t1 := wskit.ConnMeta{ClientType: "web", TabID: "t1"}
	t2 := wskit.ConnMeta{ClientType: "web", TabID: "t2"}
	if t1.SlotKey() == base.SlotKey() || t1.SlotKey() == t2.SlotKey() {
		t.Fatalf("不同 tab 的槽位应互不相同: %q %q %q", base.SlotKey(), t1.SlotKey(), t2.SlotKey())
	}
	if !strings.HasPrefix(t1.SlotKey(), "web") || !strings.HasSuffix(t1.SlotKey(), "t1") {
		t.Fatalf("带 tab 的槽位 = %q", t1.SlotKey())
	}
	if t1.SlotKey() != (wskit.ConnMeta{ClientType: "web", TabID: "t1"}).SlotKey() {
		t.Fatal("相同字段的槽位必须稳定")
	}
}

// TestUnitErrorsAndCloseCodes 校验导出错误互不相同，且 4 个自定义关闭码固定为 4000-4003
func TestUnitErrorsAndCloseCodes(t *testing.T) {
	errs := []error{
		wskit.ErrClosed,
		wskit.ErrConnClosed,
		wskit.ErrQueueFull,
		wskit.ErrQueueByteLimit,
		wskit.ErrConnNotFound,
	}
	for i := range errs {
		if errs[i] == nil {
			t.Fatalf("第 %d 个错误为 nil", i)
		}
		for j := i + 1; j < len(errs); j++ {
			if errs[i] == errs[j] {
				t.Fatalf("错误 %d 与 %d 重复", i, j)
			}
		}
	}

	codes := map[string]int{
		"CloseCodeReplaced":      wskit.CloseCodeReplaced,
		"CloseCodeRemoved":       wskit.CloseCodeRemoved,
		"CloseCodeRouteMismatch": wskit.CloseCodeRouteMismatch,
		"CloseCodeSlowConsumer":  wskit.CloseCodeSlowConsumer,
	}
	want := map[string]int{
		"CloseCodeReplaced":      4000,
		"CloseCodeRemoved":       4001,
		"CloseCodeRouteMismatch": 4002,
		"CloseCodeSlowConsumer":  4003,
	}
	for name, code := range codes {
		if code != want[name] {
			t.Fatalf("%s = %d, want %d", name, code, want[name])
		}
	}
}

// TestUnitConnAccessors 校验连接元信息与连接级 KV 的语义
func TestUnitConnAccessors(t *testing.T) {
	connCh := make(chan *wskit.Conn, 1)
	reqCh := make(chan *http.Request, 1)
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnAuthn: testAuth,
		OnConnect: func(c *wskit.Conn, r *http.Request) {
			connCh <- c
			reqCh <- r
		},
	})
	hub.SetClientType(queryClientType)
	hub.SetMultiTab("web")

	ws := dialWSQuery(t, url, "uid=u1&client=web&tab=t9")
	defer teardown(stop, []*websocket.Conn{ws})

	var c *wskit.Conn
	select {
	case c = <-connCh:
	case <-time.After(3 * time.Second):
		t.Fatal("OnConnect 未回调")
	}

	if c.ConnID() == "" || c.UserID() != "u1" || c.ClientType() != "web" || c.TabID() != "t9" {
		t.Fatalf("连接字段异常: id=%q user=%q client=%q tab=%q",
			c.ConnID(), c.UserID(), c.ClientType(), c.TabID())
	}
	if c.RemoteAddr() == "" {
		t.Fatal("RemoteAddr 为空")
	}
	select {
	case r := <-reqCh:
		if r == nil || r.URL.Query().Get("uid") != "u1" {
			t.Fatalf("OnConnect request 异常: %v", r)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnConnect 未携带 request")
	}
	if c.IsSendClosed() {
		t.Fatal("新连接不应处于关闭状态")
	}

	meta := c.Meta()
	if meta.ConnID != c.ConnID() || meta.UserID != c.UserID() ||
		meta.ClientType != c.ClientType() || meta.TabID != c.TabID() ||
		meta.NodeID != hub.NodeID() {
		t.Fatalf("Meta = %+v", meta)
	}

	// Set 传 nil 等价于删除
	c.Set("k", 1)
	c.Set("k", nil)
	if _, ok := c.Get("k"); ok {
		t.Fatal("Set(key, nil) 后仍能读到值")
	}

	_ = ws.Close()
	waitCond(t, 3*time.Second, func() bool { return c.IsSendClosed() })
}

// TestUnitCloseReasonTruncation 校验超长关闭原因会按 UTF-8 边界截断到 123 字节内
func TestUnitCloseReasonTruncation(t *testing.T) {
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
		t.Fatal("OnConnect 未回调")
	}

	reason := strings.Repeat("中", 100) // 300 字节，必然超长
	c.CloseWithCode(wskit.CloseCodeRemoved, reason)
	// IsSendClosed 表示已不再接受发送，需等待 jobs 排空完成后才置位
	waitCond(t, 3*time.Second, func() bool { return c.IsSendClosed() })

	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Second))
	var ce *websocket.CloseError
	for {
		_, _, err := ws.ReadMessage()
		if err == nil {
			continue
		}
		if !errors.As(err, &ce) {
			t.Fatalf("读错误 = %v, want CloseError", err)
		}
		break
	}
	if ce.Code != wskit.CloseCodeRemoved {
		t.Fatalf("关闭码 = %d", ce.Code)
	}
	if len(ce.Text) > 123 {
		t.Fatalf("关闭原因长度 = %d, want <= 123", len(ce.Text))
	}
	if !utf8.ValidString(ce.Text) {
		t.Fatalf("关闭原因不是合法 UTF-8: %q", ce.Text)
	}
}

// TestUnitCloseIdempotent 校验重复关闭不会改写首次关闭码
func TestUnitCloseIdempotent(t *testing.T) {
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
		t.Fatal("OnConnect 未回调")
	}

	c.Close()
	c.CloseWithCode(wskit.CloseCodeReplaced, "again")
	expectCloseCode(t, ws, websocket.CloseNormalClosure)
}

// TestUnitContextBind 校验 Context 的 Route/Data/Bind 行为，包括缺省 data 与非法 JSON
func TestUnitContextBind(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
	defer stop()

	hub.Handle("/ok", func(c *wskit.Context) {
		var v struct {
			N int `json:"n"`
		}
		if c.Route() != "/ok" || string(c.Data()) != `{"n": 1}` {
			_ = c.SendText("meta-bad")
			return
		}
		if err := c.Bind(&v); err != nil || v.N != 1 {
			_ = c.SendText("bind-bad")
			return
		}
		_ = c.SendText("ok")
	})
	hub.Handle("/empty", func(c *wskit.Context) {
		var v struct{ A int }
		if len(c.Data()) != 0 {
			_ = c.SendText("data-not-empty")
			return
		}
		if err := c.Bind(&v); err != nil {
			_ = c.SendText("bind-err")
			return
		}
		_ = c.SendText("empty-ok")
	})
	hub.Handle("/bad", func(c *wskit.Context) {
		var v struct{ A int }
		if err := c.Bind(&v); err == nil {
			_ = c.SendText("want-error")
			return
		}
		_ = c.SendText("bad-ok")
	})

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	cases := []struct {
		frame string
		want  string
	}{
		{`{"route":"/ok","data":{"n": 1}}`, "ok"},
		{`{"route":"/empty"}`, "empty-ok"},
		{`{"route":"/bad","data":"oops"}`, "bad-ok"},
	}
	for _, tc := range cases {
		if err := ws.WriteMessage(websocket.TextMessage, []byte(tc.frame)); err != nil {
			t.Fatalf("write %s: %v", tc.frame, err)
		}
		if got := readTextMsg(t, ws); got != tc.want {
			t.Fatalf("frame=%s resp=%q, want %q", tc.frame, got, tc.want)
		}
	}
}

// TestUnitSendInvalidMessageType 校验 Send 只接受文本帧与二进制帧：
// PING/PONG/关闭帧等控制帧会立即返回 ErrInvalidMessageType，且不占用发送队列、不影响连接后续收发
func TestUnitSendInvalidMessageType(t *testing.T) {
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
		t.Fatal("OnConnect 未回调")
	}

	for _, typ := range []int{websocket.PingMessage, websocket.PongMessage, websocket.CloseMessage, 0} {
		if err := c.Send(wskit.Message{Type: typ, Data: []byte("x")}); !errors.Is(err, wskit.ErrInvalidMessageType) {
			t.Fatalf("Send(type=%d) err = %v, want ErrInvalidMessageType", typ, err)
		}
	}

	// 非法类型被拒绝后，连接仍可正常发送合法消息
	if err := c.SendText("ok"); err != nil {
		t.Fatalf("SendText: %v", err)
	}
	if got := readTextMsg(t, ws); got != "ok" {
		t.Fatalf("resp = %q, want ok", got)
	}
}

// TestUnitSetHooksMerge 校验 SetHooks 只覆盖非 nil 字段：
// 先注入 OnConnect、再注入 OnMessage，两次注入的回调都应生效而不是互相覆盖
func TestUnitSetHooksMerge(t *testing.T) {
	connected := make(chan struct{}, 1)
	msgCh := make(chan string, 1)

	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
		OnConnect: func(*wskit.Conn, *http.Request) {
			select {
			case connected <- struct{}{}:
			default:
			}
		},
	})
	defer stop()

	// 第二次注入只提供 OnMessage，OnConnect 必须保留
	hub.SetHooks(wskit.Hooks{
		OnMessage: func(_ *wskit.Conn, data []byte) {
			select {
			case msgCh <- string(data):
			default:
			}
		},
	})

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	select {
	case <-connected:
	case <-time.After(3 * time.Second):
		t.Fatal("第二次 SetHooks 后 OnConnect 丢失")
	}
	if err := ws.WriteMessage(websocket.TextMessage, []byte("hi")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case got := <-msgCh:
		if got != "hi" {
			t.Fatalf("OnMessage = %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("OnMessage 未生效")
	}
}

// TestUnitRouterOverride 校验同一路由重复注册时以后注册的 handler 为准
func TestUnitRouterOverride(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
	defer stop()

	var firstHits atomic.Int64
	hub.Handle("/x", func(c *wskit.Context) {
		firstHits.Add(1)
		_ = c.SendText("first")
	})
	hub.Handle("/x", func(c *wskit.Context) { _ = c.SendText("second") })

	ws := dialWS(t, url)
	defer teardown(stop, []*websocket.Conn{ws})

	if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"route":"/x","data":null}`)); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readTextMsg(t, ws); got != "second" {
		t.Fatalf("resp = %q, want second", got)
	}
	if n := firstHits.Load(); n != 0 {
		t.Fatalf("旧 handler 被调用 %d 次", n)
	}
}
