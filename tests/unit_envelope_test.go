package tests

import (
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
// 路由判定规则、大小写、空白、非字符串值与各种容易误判的原始帧。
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
