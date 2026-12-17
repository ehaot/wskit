package tests

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// 本文件用内存替身（fakeRegistry / fakeForwarder）对 Hub 的跨节点发送、
// 顶替 kick、转发消息处理、批量分片与节点 ID 重订阅做单元测试，不依赖 Redis

// fwdPayload 与库内 forwardedPayload 的 JSON 结构保持一致
type fwdPayload struct {
	Kind    int      `json:"kind"`
	ConnID  string   `json:"connId,omitempty"`
	ConnIDs []string `json:"connIds,omitempty"`
	All     bool     `json:"all,omitempty"`
	Origin  string   `json:"origin,omitempty"`
	MsgType int      `json:"msgType,omitempty"`
	Data    []byte   `json:"data,omitempty"`
	Reason  string   `json:"reason,omitempty"`
}

func encodeFwd(t *testing.T, p fwdPayload) []byte {
	t.Helper()
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("marshal forwarded payload: %v", err)
	}
	return b
}

func decodeFwd(t *testing.T, b []byte) fwdPayload {
	t.Helper()
	var p fwdPayload
	if err := json.Unmarshal(b, &p); err != nil {
		t.Fatalf("unmarshal forwarded payload: %v", err)
	}
	return p
}

// ---------------------------------------------------------------- 替身实现

type fakeRegistry struct {
	mu      sync.Mutex
	byConn  map[string]wskit.ConnMeta
	byUser  map[string][]wskit.ConnMeta
	evicted *wskit.ConnMeta
	lookErr error
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{
		byConn: make(map[string]wskit.ConnMeta),
		byUser: make(map[string][]wskit.ConnMeta),
	}
}

func (r *fakeRegistry) setEvicted(m wskit.ConnMeta) {
	r.mu.Lock()
	r.evicted = &m
	r.mu.Unlock()
}

func (r *fakeRegistry) setLookupErr(err error) {
	r.mu.Lock()
	r.lookErr = err
	r.mu.Unlock()
}

func (r *fakeRegistry) Register(_ context.Context, m wskit.ConnMeta) (*wskit.ConnMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byConn[m.ConnID] = m
	if m.UserID != "" {
		r.byUser[m.UserID] = append(r.byUser[m.UserID], m)
	}
	if r.evicted != nil {
		e := *r.evicted
		r.evicted = nil
		return &e, nil
	}
	return nil, nil
}

func (r *fakeRegistry) Unregister(_ context.Context, connID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.byConn[connID]
	delete(r.byConn, connID)
	if ok && m.UserID != "" {
		list := r.byUser[m.UserID]
		kept := make([]wskit.ConnMeta, 0, len(list))
		for _, x := range list {
			if x.ConnID != connID {
				kept = append(kept, x)
			}
		}
		if len(kept) == 0 {
			delete(r.byUser, m.UserID)
		} else {
			r.byUser[m.UserID] = kept
		}
	}
	return nil
}

func (r *fakeRegistry) Renew(context.Context, wskit.ConnMeta) (bool, error) { return true, nil }

func (r *fakeRegistry) LookupByUser(_ context.Context, userID string) ([]wskit.ConnMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lookErr != nil {
		return nil, r.lookErr
	}
	return append([]wskit.ConnMeta(nil), r.byUser[userID]...), nil
}

func (r *fakeRegistry) LookupByNode(_ context.Context, nodeID string) ([]wskit.ConnMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lookErr != nil {
		return nil, r.lookErr
	}
	var out []wskit.ConnMeta
	for _, m := range r.byConn {
		if m.NodeID == nodeID {
			out = append(out, m)
		}
	}
	return out, nil
}

func (r *fakeRegistry) LookupByConnID(_ context.Context, connID string) (wskit.ConnMeta, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lookErr != nil {
		return wskit.ConnMeta{}, false, r.lookErr
	}
	m, ok := r.byConn[connID]
	return m, ok, nil
}

type pubCall struct {
	target  string
	payload []byte
}

type fakeForwarder struct {
	mu           sync.Mutex
	publishErr   error
	subscribeErr error
	publishes    []pubCall
	broadcasts   [][]byte
	subscribes   []string
	unsubscribes []string
	handler      func([]byte)
}

func (f *fakeForwarder) Publish(_ context.Context, target string, payload []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.publishErr != nil {
		return f.publishErr
	}
	f.publishes = append(f.publishes, pubCall{target: target, payload: append([]byte(nil), payload...)})
	return nil
}

func (f *fakeForwarder) Broadcast(_ context.Context, payload []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.publishErr != nil {
		return f.publishErr
	}
	f.broadcasts = append(f.broadcasts, append([]byte(nil), payload...))
	return nil
}

func (f *fakeForwarder) Subscribe(_ context.Context, nodeID string, h func([]byte)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subscribes = append(f.subscribes, nodeID)
	if f.subscribeErr != nil {
		return f.subscribeErr
	}
	f.handler = h
	return nil
}

func (f *fakeForwarder) Unsubscribe(_ context.Context, nodeID string) error {
	f.mu.Lock()
	f.unsubscribes = append(f.unsubscribes, nodeID)
	f.mu.Unlock()
	return nil
}

func (f *fakeForwarder) Close() error { return nil }

func (f *fakeForwarder) setPublishErr(err error) {
	f.mu.Lock()
	f.publishErr = err
	f.mu.Unlock()
}

func (f *fakeForwarder) setSubscribeErr(err error) {
	f.mu.Lock()
	f.subscribeErr = err
	f.mu.Unlock()
}

func (f *fakeForwarder) snapshotPublishes() []pubCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pubCall(nil), f.publishes...)
}

func (f *fakeForwarder) snapshotBroadcasts() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.broadcasts...)
}

func (f *fakeForwarder) snapshotSubscribes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.subscribes...)
}

func (f *fakeForwarder) snapshotUnsubscribes() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.unsubscribes...)
}

func (f *fakeForwarder) handlerFn() func([]byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handler
}

func (f *fakeForwarder) reset() {
	f.mu.Lock()
	f.publishes = nil
	f.broadcasts = nil
	f.mu.Unlock()
}

// ---------------------------------------------------------------- 用例

// TestUnitForwardRemoteSend 覆盖 SendConn / SendUser / SendUserClient 的跨节点分支
func TestUnitForwardRemoteSend(t *testing.T) {
	freg := newFakeRegistry()
	freg.byConn["remote-1"] = wskit.ConnMeta{ConnID: "remote-1", UserID: "u1", ClientType: "web", NodeID: "other"}
	freg.byConn["ghost"] = wskit.ConnMeta{ConnID: "ghost", UserID: "u2", ClientType: "web", NodeID: "self"}
	freg.byUser["u1"] = []wskit.ConnMeta{
		{ConnID: "remote-1", UserID: "u1", ClientType: "web", NodeID: "other"},
		{ConnID: "remote-2", UserID: "u1", ClientType: "app", NodeID: "other"},
	}
	freg.byUser["u2"] = []wskit.ConnMeta{{ConnID: "ghost", UserID: "u2", NodeID: "self"}}

	ff := &fakeForwarder{}
	hub := wskit.NewWithConfig(wskit.Config{ReadDeadline: time.Second})
	if err := hub.SetNodeID("self"); err != nil {
		t.Fatalf("SetNodeID: %v", err)
	}
	hub.SetRegistry(freg)
	if err := hub.SetForwarder(ff); err != nil {
		t.Fatalf("SetForwarder: %v", err)
	}
	defer func() { _ = hub.Close(context.Background()) }()

	if err := hub.SendConn("remote-1", wskit.Text("hi")); err != nil {
		t.Fatalf("SendConn: %v", err)
	}
	pubs := ff.snapshotPublishes()
	if len(pubs) != 1 || pubs[0].target != "other" {
		t.Fatalf("publishes = %+v", pubs)
	}
	p := decodeFwd(t, pubs[0].payload)
	if p.Kind != 0 || p.ConnID != "remote-1" || p.MsgType != websocket.TextMessage || string(p.Data) != "hi" {
		t.Fatalf("转发载荷 = %+v", p)
	}

	// 注册在本机但连接池不存在：视为已断开
	if err := hub.SendConn("ghost", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendConn(ghost) err = %v", err)
	}

	ff.reset()
	if err := hub.SendUser("u1", wskit.Text("u")); err != nil {
		t.Fatalf("SendUser: %v", err)
	}
	if n := len(ff.snapshotPublishes()); n != 2 {
		t.Fatalf("SendUser 跨节点 publish 次数 = %d, want 2", n)
	}

	ff.reset()
	if err := hub.SendUserClient("u1", "app", wskit.Text("ua")); err != nil {
		t.Fatalf("SendUserClient: %v", err)
	}
	pubs = ff.snapshotPublishes()
	if len(pubs) != 1 {
		t.Fatalf("SendUserClient publish 次数 = %d, want 1", len(pubs))
	}
	if p := decodeFwd(t, pubs[0].payload); p.ConnID != "remote-2" {
		t.Fatalf("SendUserClient 目标 = %q, want remote-2", p.ConnID)
	}

	// 本机 meta 但连接池没有对应连接
	if err := hub.SendUser("u2", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("SendUser(u2) err = %v", err)
	}

	// 注册表查询失败应原样返回
	boom := errors.New("redis down")
	freg.setLookupErr(boom)
	if err := hub.SendConn("whatever", wskit.Text("x")); !errors.Is(err, boom) {
		t.Fatalf("SendConn 查询失败 err = %v", err)
	}
}

// TestUnitForwardKickOnUpgrade 覆盖连接建立时顶替远端旧连接并发送 kick
func TestUnitForwardKickOnUpgrade(t *testing.T) {
	t.Run("remote-evicted", func(t *testing.T) {
		freg := newFakeRegistry()
		freg.setEvicted(wskit.ConnMeta{ConnID: "old-conn", UserID: "u1", ClientType: "web", NodeID: "other"})
		ff := &fakeForwarder{}
		_, url, stop := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
			"self", freg, ff, wskit.Hooks{OnConnAuthn: testAuth})
		defer stop()

		ws := dialWSQuery(t, url, "uid=u1&client=web")
		defer closeAll([]*websocket.Conn{ws})

		waitCond(t, 3*time.Second, func() bool { return len(ff.snapshotPublishes()) == 1 })
		pub := ff.snapshotPublishes()[0]
		if pub.target != "other" {
			t.Fatalf("kick 目标节点 = %q", pub.target)
		}
		p := decodeFwd(t, pub.payload)
		if p.Kind != 1 || p.ConnID != "old-conn" || p.Reason == "" {
			t.Fatalf("kick 载荷 = %+v", p)
		}
	})

	t.Run("same-node-evicted", func(t *testing.T) {
		freg := newFakeRegistry()
		freg.setEvicted(wskit.ConnMeta{ConnID: "old-conn", UserID: "u1", ClientType: "web", NodeID: "self"})
		ff := &fakeForwarder{}
		hub, url, stop := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
			"self", freg, ff, wskit.Hooks{OnConnAuthn: testAuth})
		defer stop()

		ws := dialWSQuery(t, url, "uid=u1&client=web")
		defer closeAll([]*websocket.Conn{ws})

		waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })
		time.Sleep(300 * time.Millisecond)
		if n := len(ff.snapshotPublishes()); n != 0 {
			t.Fatalf("同节点顶替不应发送 kick，publish 次数 = %d", n)
		}
	})
}

type fwdFixture struct {
	hub     *wskit.Hub
	ff      *fakeForwarder
	ca, cb  *wskit.Conn
	wa, wb  *websocket.Conn
	cleanup func()
}

func newFwdFixture(t *testing.T) *fwdFixture {
	t.Helper()
	ff := &fakeForwarder{}
	hub, url, stop := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
		"self", newFakeRegistry(), ff, wskit.Hooks{OnConnAuthn: testAuth})
	hub.SetClientType(queryClientType)

	wa := dialWSQuery(t, url, "uid=ua&client=web")
	wb := dialWSQuery(t, url, "uid=ub&client=app")
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 2 })

	return &fwdFixture{
		hub: hub,
		ff:  ff,
		ca:  hub.ConnByUserClient("ua", "web"),
		cb:  hub.ConnByUserClient("ub", "app"),
		wa:  wa,
		wb:  wb,
		cleanup: func() {
			stop()
			closeAll([]*websocket.Conn{wa, wb})
		},
	}
}

// TestUnitHandleForwarded 覆盖接收端处理转发消息与 kick 的行为
func TestUnitHandleForwarded(t *testing.T) {
	t.Run("kick", func(t *testing.T) {
		f := newFwdFixture(t)
		defer f.cleanup()
		h := f.ff.handlerFn()
		if h == nil {
			t.Fatal("转发器未注册 handler")
		}
		h(encodeFwd(t, fwdPayload{Kind: 1, ConnID: f.ca.ConnID(), Reason: "zombie"}))
		expectCloseCode(t, f.wa, wskit.CloseCodeReplaced)
	})

	t.Run("single", func(t *testing.T) {
		f := newFwdFixture(t)
		defer f.cleanup()
		f.ff.handlerFn()(encodeFwd(t, fwdPayload{
			Kind: 0, ConnID: f.cb.ConnID(), MsgType: websocket.TextMessage, Data: []byte("hi"),
		}))
		if got := readTextMsg(t, f.wb); got != "hi" {
			t.Fatalf("单发消息 = %q", got)
		}
	})

	t.Run("batch", func(t *testing.T) {
		f := newFwdFixture(t)
		defer f.cleanup()
		f.ff.handlerFn()(encodeFwd(t, fwdPayload{
			Kind: 0, ConnIDs: []string{f.ca.ConnID(), f.cb.ConnID()},
			MsgType: websocket.TextMessage, Data: []byte("batch"),
		}))
		if got := readTextMsg(t, f.wa); got != "batch" {
			t.Fatalf("批量消息 a = %q", got)
		}
		if got := readTextMsg(t, f.wb); got != "batch" {
			t.Fatalf("批量消息 b = %q", got)
		}
	})

	t.Run("broadcast-self-skipped", func(t *testing.T) {
		f := newFwdFixture(t)
		defer f.cleanup()
		f.ff.handlerFn()(encodeFwd(t, fwdPayload{
			Kind: 0, All: true, Origin: "self", MsgType: websocket.TextMessage, Data: []byte("skip"),
		}))
		expectNoMessage(t, f.wa, 200*time.Millisecond)
	})

	t.Run("broadcast-other", func(t *testing.T) {
		f := newFwdFixture(t)
		defer f.cleanup()
		f.ff.handlerFn()(encodeFwd(t, fwdPayload{
			Kind: 0, All: true, Origin: "other", MsgType: websocket.TextMessage, Data: []byte("all"),
		}))
		if got := readTextMsg(t, f.wa); got != "all" {
			t.Fatalf("广播消息 a = %q", got)
		}
		if got := readTextMsg(t, f.wb); got != "all" {
			t.Fatalf("广播消息 b = %q", got)
		}
	})

	t.Run("malformed", func(t *testing.T) {
		f := newFwdFixture(t)
		defer f.cleanup()
		f.ff.handlerFn()([]byte("{not-json"))
		// 坏包不应影响后续正常转发
		f.ff.handlerFn()(encodeFwd(t, fwdPayload{
			Kind: 0, ConnID: f.cb.ConnID(), MsgType: websocket.TextMessage, Data: []byte("ok"),
		}))
		if got := readTextMsg(t, f.wb); got != "ok" {
			t.Fatalf("坏包后的正常消息 = %q", got)
		}
	})
}

// TestUnitForwardedQueueFullReported 校验接收端转发投递遇到发送队列满时：
// 聚合错误可通过 errors.Is 识别 ErrSendQueueFull，且同一条 payload 只上报一次
func TestUnitForwardedQueueFullReported(t *testing.T) {
	errCh := make(chan error, 4)
	hub, url, conns, stop := startHubBlockingWriteWithConfig(t,
		wskit.Config{SendQueueSize: 1},
		wskit.Hooks{
			OnConnAuthn: testAuth,
			OnError:     func(_ *wskit.Conn, err error) { errCh <- err },
		})
	defer stop()

	ff := &fakeForwarder{}
	if err := hub.SetForwarder(ff); err != nil {
		t.Fatalf("SetForwarder: %v", err)
	}
	handler := ff.handlerFn()
	if handler == nil {
		t.Fatal("转发器未注册 handler")
	}

	ws := dialWSQuery(t, url, "uid=u1")
	defer closeAll([]*websocket.Conn{ws})

	// 让首次写出阻塞，随后占满唯一的发送队列槽位
	bc := blockFirstWrite(t, hub, conns)
	defer func() { bc.release <- errors.New("forced write failure") }()

	c := hub.Conns()[0]
	if err := c.SendText("q1"); err != nil {
		t.Fatalf("占满发送队列失败: %v", err)
	}

	handler(encodeFwd(t, fwdPayload{
		Kind: 0, ConnID: c.ConnID(), MsgType: websocket.TextMessage, Data: []byte("fwd"),
	}))

	select {
	case err := <-errCh:
		if !errors.Is(err, wskit.ErrSendQueueFull) {
			t.Fatalf("上报错误 = %v, want ErrSendQueueFull", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待转发投递失败上报超时")
	}

	// 聚合上报：一条转发 payload 只应产生一次 OnError
	select {
	case err := <-errCh:
		t.Fatalf("同一条转发 payload 重复上报: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
}

// TestUnitForwardedInvalidMsgType 校验接收端收到非法 msgType 的转发载荷时：
// 只上报一次 ErrInvalidMessageType，且不向本地连接投递该消息
func TestUnitForwardedInvalidMsgType(t *testing.T) {
	errCh := make(chan error, 4)
	ff := &fakeForwarder{}
	hub, url, stop := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
		"self", newFakeRegistry(), ff, wskit.Hooks{
			OnConnAuthn: testAuth,
			OnError:     func(_ *wskit.Conn, err error) { errCh <- err },
		})
	defer stop()

	ws := dialWSQuery(t, url, "uid=ua&client=web")
	defer closeAll([]*websocket.Conn{ws})
	waitCond(t, 3*time.Second, func() bool { return hub.Count() == 1 })

	c := hub.Conns()[0]
	ff.handlerFn()(encodeFwd(t, fwdPayload{
		Kind: 0, ConnID: c.ConnID(), MsgType: websocket.PingMessage, Data: []byte("bad"),
	}))

	select {
	case err := <-errCh:
		if !errors.Is(err, wskit.ErrInvalidMessageType) {
			t.Fatalf("上报错误 = %v, want ErrInvalidMessageType", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待非法消息类型上报超时")
	}

	// 非法载荷不应投递给本地连接
	expectNoMessage(t, ws, 200*time.Millisecond)

	select {
	case err := <-errCh:
		t.Fatalf("非法载荷重复上报: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
}

// TestUnitForwardBatchSize 校验跨节点批量转发按 512 条分片，并传递 publish 错误
func TestUnitForwardBatchSize(t *testing.T) {
	const total = 600
	freg := newFakeRegistry()
	ids := make([]string, 0, total)
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("r-%03d", i)
		ids = append(ids, id)
		freg.byConn[id] = wskit.ConnMeta{ConnID: id, UserID: fmt.Sprintf("u-%d", i), NodeID: "other"}
	}

	ff := &fakeForwarder{}
	hub := wskit.NewWithConfig(wskit.Config{ReadDeadline: time.Second})
	if err := hub.SetNodeID("self"); err != nil {
		t.Fatalf("SetNodeID: %v", err)
	}
	hub.SetRegistry(freg)
	if err := hub.SetForwarder(ff); err != nil {
		t.Fatalf("SetForwarder: %v", err)
	}
	defer func() { _ = hub.Close(context.Background()) }()

	if err := hub.SendMultiConn(ids, wskit.Text("m")); err != nil {
		t.Fatalf("SendMultiConn: %v", err)
	}
	pubs := ff.snapshotPublishes()
	if len(pubs) != 2 {
		t.Fatalf("publish 次数 = %d, want 2", len(pubs))
	}
	p0 := decodeFwd(t, pubs[0].payload)
	p1 := decodeFwd(t, pubs[1].payload)
	if len(p0.ConnIDs) != 512 || len(p1.ConnIDs) != total-512 {
		t.Fatalf("分片大小 = %d / %d", len(p0.ConnIDs), len(p1.ConnIDs))
	}
	for _, p := range []fwdPayload{p0, p1} {
		if p.Kind != 0 || p.MsgType != websocket.TextMessage || string(p.Data) != "m" {
			t.Fatalf("分片载荷 = %+v", p)
		}
	}

	boom := errors.New("publish failed")
	ff.setPublishErr(boom)
	if err := hub.SendMultiConn(ids[:1], wskit.Text("x")); !errors.Is(err, boom) {
		t.Fatalf("publish 失败 err = %v", err)
	}
}

// TestUnitSetNodeIDResubscribe 校验节点 ID 切换时的订阅迁移与失败回退
func TestUnitSetNodeIDResubscribe(t *testing.T) {
	ff := &fakeForwarder{}
	hub := wskit.NewWithConfig(wskit.Config{ReadDeadline: time.Second})
	if err := hub.SetNodeID("n1"); err != nil {
		t.Fatalf("SetNodeID(n1): %v", err)
	}
	if err := hub.SetForwarder(ff); err != nil {
		t.Fatalf("SetForwarder: %v", err)
	}
	if got := ff.snapshotSubscribes(); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("初次订阅 = %v", got)
	}

	// 订阅新节点失败：返回错误并保留旧 nodeID
	subErr := errors.New("subscribe failed")
	ff.setSubscribeErr(subErr)
	if err := hub.SetNodeID("n2"); !errors.Is(err, subErr) {
		t.Fatalf("订阅失败 err = %v, want %v", err, subErr)
	}
	if got := hub.NodeID(); got != "n1" {
		t.Fatalf("订阅失败后 NodeID = %q, want n1", got)
	}
	if got := ff.snapshotSubscribes(); len(got) != 2 || got[1] != "n2" {
		t.Fatalf("订阅记录 = %v", got)
	}

	// 恢复正常：订阅新节点后退订旧节点
	ff.setSubscribeErr(nil)
	if err := hub.SetNodeID("n3"); err != nil {
		t.Fatalf("SetNodeID(n3): %v", err)
	}
	if got := hub.NodeID(); got != "n3" {
		t.Fatalf("NodeID = %q, want n3", got)
	}
	if got := ff.snapshotSubscribes(); got[len(got)-1] != "n3" {
		t.Fatalf("订阅记录 = %v", got)
	}
	if got := ff.snapshotUnsubscribes(); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("退订记录 = %v", got)
	}
	_ = hub.Close(context.Background())

	// SetForwarder 首次订阅失败：返回错误，forwarderSubscribed 保持 false，SetNodeID 直接生效
	ff2 := &fakeForwarder{subscribeErr: errors.New("boom")}
	hub2 := wskit.NewWithConfig(wskit.Config{ReadDeadline: time.Second})
	if err := hub2.SetForwarder(ff2); err == nil {
		t.Fatal("SetForwarder 订阅失败应返回错误")
	}
	if err := hub2.SetNodeID("direct"); err != nil {
		t.Fatalf("SetNodeID: %v", err)
	}
	if got := hub2.NodeID(); got != "direct" {
		t.Fatalf("订阅失败后 SetNodeID = %q, want direct", got)
	}
	if got := ff2.snapshotSubscribes(); len(got) != 1 {
		t.Fatalf("不应重复订阅，记录 = %v", got)
	}
	_ = hub2.Close(context.Background())
}
