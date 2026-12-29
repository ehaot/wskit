package tests

import (
	"encoding/json"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

type routedHit struct {
	route string
	data  string
}

// TestUnitEnvelopeDetection 覆盖 hasRoute / decodeEnvelope 的分支：
// 路由判定规则、大小写、空白、非字符串值与各种容易误判的原始帧
func TestUnitEnvelopeDetection(t *testing.T) {
	cases := []struct {
		name   string
		frame  string
		routed bool
		route  string
		data   string // routed == true 时 ctx.Data() 的期望值
	}{
		{"basic", `{"route":"/r","data":{"a":1}}`, true, "/r", `{"a":1}`},
		{"leading-space", " \r\n\t" + `{"route":"/r","data":1}`, true, "/r", "1"},
		{"uppercase-key", `{"ROUTE":"/r","data":1}`, true, "/r", "1"},
		{"mixed-case-key", `{"RoUtE":"/r","data":[1,2]}`, true, "/r", "[1,2]"},
		{"spaces-around-colon", `{ "route" : "/r" , "data" : "v" }`, true, "/r", `"v"`},
		{"late-route", `{"data":1,"route":"/late"}`, true, "/late", "1"},
		{"first-route-empty", `{"route":"","x":1,"route":"/second"}`, false, "", ""},
		{"empty-route", `{"route":""}`, false, "", ""},
		{"numeric-route", `{"route":123}`, false, "", ""},
		{"null-route", `{"route":null}`, false, "", ""},
		{"route-as-value", `{"a":"route","b":1}`, false, "", ""},
		{"nested-route", `{"a":{"route":"/nested"}}`, false, "", ""},
		{"route-prefix-key", `{"routex":"/r"}`, false, "", ""},
		{"short-route-prefix", `{"route":`, false, "", ""},
		{"len10-route-no-value", `{"route":"`, false, "", ""},
		{"len11-route-truncated", `{"route":"a`, false, "", ""},
		{"short-with-leading-space", "   {", false, "", ""},
		{"plain-text", `hello`, false, "", ""},
		{"numeric-json", `123`, false, "", ""},
		{"json-string", `"route"`, false, "", ""},
		{"json-array", `[{"route":"/r"}]`, false, "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawCh := make(chan string, 1)
			routedCh := make(chan routedHit, 1)

			hub, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
				OnMessage: func(_ *wskit.Conn, data []byte) { rawCh <- string(data) },
			})
			defer stop()

			// 注册哨兵路由，确保路由表非空，从而覆盖 hasRoute / decodeEnvelope 的判定分支
			hub.Handle("/__sentinel__", func(*wskit.Context) {})
			if tc.routed {
				hub.Handle(tc.route, func(c *wskit.Context) {
					routedCh <- routedHit{route: c.Route(), data: string(c.Data())}
				})
			}

			ws := dialWS(t, url)
			defer func() { _ = ws.Close() }()

			if err := ws.WriteMessage(websocket.TextMessage, []byte(tc.frame)); err != nil {
				t.Fatalf("write: %v", err)
			}

			if tc.routed {
				select {
				case got := <-routedCh:
					if got.route != tc.route || got.data != tc.data {
						t.Fatalf("handler 收到 route=%q data=%q, want route=%q data=%q",
							got.route, got.data, tc.route, tc.data)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("路由 handler 未被调用")
				}
				select {
				case got := <-rawCh:
					t.Fatalf("路由帧不应进入 OnMessage，收到 %q", got)
				case <-time.After(100 * time.Millisecond):
				}
				return
			}

			select {
			case got := <-rawCh:
				if got != tc.frame {
					t.Fatalf("OnMessage 收到 %q, want 原始帧 %q", got, tc.frame)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("OnMessage 未被调用")
			}
			select {
			case got := <-routedCh:
				t.Fatalf("原始帧不应进入路由，命中 %+v", got)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

// TestUnitEnvelopeEmptyRouter 覆盖路由表为空时的文本帧分发：
// 1) 未设置 OnUnrouted 时所有文本帧(含带 route 格式)都作为原始消息交给 OnMessage
// 2) 设置了 OnUnrouted 时仍解析信封，带 route 帧进入 OnUnrouted，原始帧进入 OnMessage
// 3) 仅设置 OnUnrouted 时带 route 帧进入 OnUnrouted，原始帧不触发任何回调
// 4) 无任何回调时不 panic 且连接保持可用
func TestUnitEnvelopeEmptyRouter(t *testing.T) {
	t.Run("raw-fallback", func(t *testing.T) {
		rawCh := make(chan string, 5)
		_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
			OnMessage: func(_ *wskit.Conn, data []byte) { rawCh <- string(data) },
		})
		defer stop()

		ws := dialWS(t, url)
		defer func() { _ = ws.Close() }()

		frames := []string{
			`{"route":"/r","data":{"a":1}}`,
			`{"route":""}`,
			`{"route":123}`,
			`{"a":"route"}`,
			`plain`,
		}
		for _, frame := range frames {
			if err := ws.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
				t.Fatalf("write: %v", err)
			}
		}
		for _, want := range frames {
			select {
			case got := <-rawCh:
				if got != want {
					t.Fatalf("OnMessage 收到 %q, want %q", got, want)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("OnMessage 未收到 %q", want)
			}
		}
	})

	t.Run("keep-on-unrouted", func(t *testing.T) {
		rawCh := make(chan string, 1)
		unroutedCh := make(chan routedHit, 1)
		_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
			OnMessage: func(_ *wskit.Conn, data []byte) { rawCh <- string(data) },
			OnUnrouted: func(_ *wskit.Conn, route string, data json.RawMessage) {
				unroutedCh <- routedHit{route: route, data: string(data)}
			},
		})
		defer stop()

		ws := dialWS(t, url)
		defer func() { _ = ws.Close() }()

		if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"route":"/missing","data":1}`)); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case got := <-unroutedCh:
			if got.route != "/missing" || got.data != "1" {
				t.Fatalf("OnUnrouted 收到 %+v", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("OnUnrouted 未回调")
		}
		select {
		case got := <-rawCh:
			t.Fatalf("带 route 的帧不应进入 OnMessage，收到 %q", got)
		case <-time.After(100 * time.Millisecond):
		}

		if err := ws.WriteMessage(websocket.TextMessage, []byte(`raw`)); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case got := <-rawCh:
			if got != "raw" {
				t.Fatalf("OnMessage 收到 %q, want raw", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("原始帧未进入 OnMessage")
		}
	})

	t.Run("unrouted-only", func(t *testing.T) {
		unroutedCh := make(chan routedHit, 1)
		_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{
			OnUnrouted: func(_ *wskit.Conn, route string, data json.RawMessage) {
				unroutedCh <- routedHit{route: route, data: string(data)}
			},
		})
		defer stop()

		ws := dialWS(t, url)
		defer func() { _ = ws.Close() }()

		// 原始帧没有 OnMessage 回调，应被丢弃而不是触发 OnUnrouted
		if err := ws.WriteMessage(websocket.TextMessage, []byte(`plain`)); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case got := <-unroutedCh:
			t.Fatalf("原始帧不应触发 OnUnrouted，收到 %+v", got)
		case <-time.After(100 * time.Millisecond):
		}

		if err := ws.WriteMessage(websocket.TextMessage, []byte(`{"route":"/missing","data":2}`)); err != nil {
			t.Fatalf("write: %v", err)
		}
		select {
		case got := <-unroutedCh:
			if got.route != "/missing" || got.data != "2" {
				t.Fatalf("OnUnrouted 收到 %+v", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("OnUnrouted 未回调")
		}
	})

	t.Run("no-hooks", func(t *testing.T) {
		_, url, stop := startHub(t, wskit.Config{ReadDeadline: 10 * time.Second}, wskit.Hooks{})
		defer stop()

		ws := dialWS(t, url)
		defer func() { _ = ws.Close() }()

		for _, frame := range []string{`{"route":"/r","data":1}`, `plain`} {
			if err := ws.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
				t.Fatalf("write: %v", err)
			}
		}
		// 应用层心跳仍能正常响应，说明空路由跳过分发后连接保持可用
		if err := ws.WriteMessage(websocket.TextMessage, []byte("PING")); err != nil {
			t.Fatalf("write ping: %v", err)
		}
		_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, msg, err := ws.ReadMessage()
		if err != nil {
			t.Fatalf("read pong: %v", err)
		}
		if string(msg) != "PONG" {
			t.Fatalf("收到 %q, want PONG", msg)
		}
	})
}
