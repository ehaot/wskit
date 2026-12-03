package tests

import (
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// TestRouteDataNotReusedAcrossFrames 锁定信封零拷贝的前提：帧缓冲在消息之间不会被复用。
//
// 路由消息的 ctx.Data() 直接引用帧缓冲（见 envelope.go 的 rawMessage）。若后续有人给 readPump
// 引入读缓冲池，handler 保留的旧 data 会被下一条消息覆盖，本测试会立即失败。
func TestRouteDataNotReusedAcrossFrames(t *testing.T) {
	hub, url, stop := startHub(t, wskit.Config{}, wskit.Hooks{})
	defer stop()

	type sample struct {
		data []byte
		addr *byte // 首字节地址，用于确认两条消息不共享同一块内存
	}
	samples := make(chan sample, 2)

	hub.Handle("/probe", func(ctx *wskit.Context) {
		d := ctx.Data()
		var a *byte
		if len(d) > 0 {
			a = &d[0]
		}
		// 故意不复制，保留对帧缓冲的引用，交给测试结束后校验
		samples <- sample{data: d, addr: a}
	})

	ws := dialWS(t, url)
	defer func() { _ = ws.Close() }()

	// 两条 payload 等长：若实现复用同一缓冲，覆盖会最彻底
	const payload1 = `{"n":1,"pad":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`
	const payload2 = `{"n":2,"pad":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}`
	if len(payload1) != len(payload2) {
		t.Fatal("两个 payload 长度必须一致")
	}

	send := func(payload string) sample {
		t.Helper()
		frame := `{"route":"/probe","data":` + payload + `}`
		if err := ws.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case s := <-samples:
			return s
		case <-time.After(3 * time.Second):
			t.Fatal("等待 handler 超时")
			return sample{}
		}
	}

	s1 := send(payload1)
	s2 := send(payload2)

	// 第二条消息处理完成后，第一条消息的 data 必须保持原样
	if got := string(s1.data); got != payload1 {
		t.Fatalf("第一条消息的 data 被改写:\n got=%q\nwant=%q", got, payload1)
	}
	if got := string(s2.data); got != payload2 {
		t.Fatalf("第二条消息的 data 不正确: got=%q want=%q", got, payload2)
	}

	if s1.addr == nil || s2.addr == nil {
		t.Fatalf("data 首字节地址异常: s1=%v s2=%v", s1.addr, s2.addr)
	}
	if s1.addr == s2.addr {
		t.Fatal("两条消息的 data 指向同一块内存，说明帧缓冲被复用")
	}
}
