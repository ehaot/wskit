package tests

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/ehaot/wskit/redisx"
	"github.com/gorilla/websocket"
)

// 集群相关测试统一使用真实 Redis（redisx 注册表 + Pub/Sub 转发器）
// 未设置 WSKIT_BENCH_REDIS_ADDR 时自动 Skip

// startClusterHubWith 按指定配置启动一个集群节点
func startClusterHubWith(t *testing.T, cfg wskit.Config, nodeID string, reg wskit.IConnRegistry,
	fwd wskit.IForwarder, hooks wskit.Hooks) (*wskit.Hub, string, func()) {
	t.Helper()
	hub := wskit.NewWithConfig(cfg)
	if err := hub.SetNodeID(nodeID); err != nil {
		t.Fatalf("SetNodeID(%q): %v", nodeID, err)
	}
	hub.SetHooks(hooks)
	hub.SetRegistry(reg)
	if err := hub.SetForwarder(fwd); err != nil {
		t.Fatalf("SetForwarder: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.Upgrade(w, r)
	}))
	return hub, wsURL(srv.URL), func() {
		srv.Close()
		_ = hub.Close(context.Background())
	}
}

// TestFeatureClusterCrossNodeSend 覆盖 A 节点向 B 节点连接的各类发送路径
func TestFeatureClusterCrossNodeSend(t *testing.T) {
	cli, prefix := newTestRedis(t)
	opt := redisx.WithKeyPrefix(prefix)
	pA := redisx.NewProvider(cli, opt)
	pB := redisx.NewProvider(cli, opt)
	hooks := wskit.Hooks{OnConnAuthn: testAuth}

	hubA, urlA, stopA := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
		"node-A", pA.Registry, pA.Forwarder, hooks)
	defer stopA()
	hubB, urlB, stopB := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
		"node-B", pB.Registry, pB.Forwarder, hooks)
	defer stopB()
	hubA.SetClientType(queryClientType)
	hubB.SetClientType(queryClientType)

	a1 := dialWSQuery(t, urlA, "uid=u1&client=web")
	b1 := dialWSQuery(t, urlB, "uid=u1&client=app")
	b2 := dialWSQuery(t, urlB, "uid=u2&client=web")
	defer func() {
		stopA()
		stopB()
		closeAll([]*websocket.Conn{a1, b1, b2})
	}()

	ctx := context.Background()
	waitCond(t, 5*time.Second, func() bool {
		metas, err := pA.Registry.LookupByUser(ctx, "u1")
		return err == nil && len(metas) == 2
	})
	waitCond(t, 5*time.Second, func() bool {
		metas, err := pA.Registry.LookupByUser(ctx, "u2")
		return err == nil && len(metas) == 1
	})
	b1ID := hubB.ConnByUserClient("u1", "app").ConnID()
	b2ID := hubB.ConnByUserClient("u2", "web").ConnID()

	// 1. 跨节点单发
	if err := hubA.SendConn(b1ID, wskit.Text("m1")); err != nil {
		t.Fatalf("集群 SendConn: %v", err)
	}
	if got := readTextMsg(t, b1); got != "m1" {
		t.Fatalf("b1 = %q", got)
	}

	// 2. 跨节点按端发送
	if err := hubA.SendUserClient("u2", "web", wskit.Text("m2")); err != nil {
		t.Fatalf("集群 SendUserClient: %v", err)
	}
	if got := readTextMsg(t, b2); got != "m2" {
		t.Fatalf("b2 = %q", got)
	}

	// 3. 跨节点按用户发送：本机 a1 与远端 b1 都收到
	if err := hubA.SendUser("u1", wskit.Text("m3")); err != nil {
		t.Fatalf("集群 SendUser: %v", err)
	}
	if got := readTextMsg(t, a1); got != "m3" {
		t.Fatalf("a1 = %q", got)
	}
	if got := readTextMsg(t, b1); got != "m3" {
		t.Fatalf("b1 = %q", got)
	}

	// 4. 跨节点批量发送
	if err := hubA.SendMultiConn([]string{b2ID}, wskit.Text("m4")); err != nil {
		t.Fatalf("集群 SendMultiConn: %v", err)
	}
	if got := readTextMsg(t, b2); got != "m4" {
		t.Fatalf("b2 = %q", got)
	}

	// 5. 跨节点多用户发送
	if err := hubA.SendMultiUser([]string{"u1"}, wskit.Text("m5")); err != nil {
		t.Fatalf("集群 SendMultiUser: %v", err)
	}
	if got := readTextMsg(t, a1); got != "m5" {
		t.Fatalf("a1 = %q", got)
	}
	if got := readTextMsg(t, b1); got != "m5" {
		t.Fatalf("b1 = %q", got)
	}

	// 6. 集群广播：每个连接恰好收到一条（Origin 跳过保证不回环）
	if err := hubA.SendAll(wskit.Text("m6")); err != nil {
		t.Fatalf("集群 SendAll: %v", err)
	}
	if got := readTextMsg(t, a1); got != "m6" {
		t.Fatalf("a1 = %q", got)
	}
	if got := readTextMsg(t, b1); got != "m6" {
		t.Fatalf("b1 = %q", got)
	}
	if got := readTextMsg(t, b2); got != "m6" {
		t.Fatalf("b2 = %q", got)
	}

	// 反向校验必须放在最后：读超时会让 gorilla 连接不可再用
	expectNoMessage(t, a1, 150*time.Millisecond)
	expectNoMessage(t, b1, 150*time.Millisecond)
	expectNoMessage(t, b2, 150*time.Millisecond)

	if err := hubA.SendConn("missing", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("集群 SendConn missing err = %v", err)
	}
	if err := hubA.SendUser("nobody", wskit.Text("x")); !errors.Is(err, wskit.ErrConnNotFound) {
		t.Fatalf("集群 SendUser missing err = %v", err)
	}
}

// TestFeatureClusterKick 验证同用户同端在另一节点重连时，旧连接会被跨节点 kick
func TestFeatureClusterKick(t *testing.T) {
	cli, prefix := newTestRedis(t)
	opt := redisx.WithKeyPrefix(prefix)
	pA := redisx.NewProvider(cli, opt)
	pB := redisx.NewProvider(cli, opt)
	hooks := wskit.Hooks{OnConnAuthn: testAuth}

	hubA, urlA, stopA := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
		"node-A", pA.Registry, pA.Forwarder, hooks)
	defer stopA()
	_, urlB, stopB := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
		"node-B", pB.Registry, pB.Forwarder, hooks)
	defer stopB()

	a := dialWSQuery(t, urlA, "uid=u1&client=web")
	defer closeAll([]*websocket.Conn{a})
	ctx := context.Background()
	waitCond(t, 5*time.Second, func() bool {
		metas, err := pA.Registry.LookupByUser(ctx, "u1")
		return err == nil && len(metas) == 1 && metas[0].NodeID == "node-A"
	})

	b := dialWSQuery(t, urlB, "uid=u1&client=web")
	defer closeAll([]*websocket.Conn{b})

	expectCloseCode(t, a, wskit.CloseCodeReplaced)
	waitCond(t, 5*time.Second, func() bool {
		metas, err := pA.Registry.LookupByUser(ctx, "u1")
		return err == nil && len(metas) == 1 && metas[0].NodeID == "node-B"
	})
	if n := hubA.Count(); n != 0 {
		t.Fatalf("旧节点连接数 = %d, want 0", n)
	}
}

// TestFeatureClusterRenewMissEvict 验证注册表条目丢失后，连续续期未命中达到阈值按 4002 驱逐
func TestFeatureClusterRenewMissEvict(t *testing.T) {
	cli, prefix := newTestRedis(t)
	opt := redisx.WithKeyPrefix(prefix)
	reg := redisx.NewRegistry(cli, opt)
	p := redisx.NewProvider(cli, opt)

	_, url, stop := startClusterHubWith(t, wskit.Config{
		ReadDeadline:            5 * time.Second,
		PingPeriod:              time.Second, // 最小值，加速续期
		RenewMismatchEvictAfter: 1,
		HandlerConcurrency:      1,
	}, "node-R", reg, p.Forwarder, wskit.Hooks{OnConnAuthn: testAuth})

	ws := dialWSQuery(t, url, "uid=u1")
	defer teardown(stop, []*websocket.Conn{ws})

	ctx := context.Background()
	waitCond(t, 5*time.Second, func() bool {
		metas, err := reg.LookupByUser(ctx, "u1")
		return err == nil && len(metas) == 1
	})

	// 模拟注册表条目丢失（TTL 过期或键被清理）：删除本前缀下的 conn hash
	iter := cli.Scan(ctx, 0, prefix+":conn:*", 100).Iterator()
	deleted := 0
	for iter.Next(ctx) {
		if err := cli.Del(ctx, iter.Val()).Err(); err == nil {
			deleted++
		}
	}
	if deleted == 0 {
		t.Fatal("未找到 conn 键，无法模拟注册表条目丢失")
	}

	expectCloseCode(t, ws, wskit.CloseCodeRouteMismatch)
}

// TestFeatureClusterRenewReplaced 验证用户槽位被其它连接抢占后，即使旧 conn 键仍在、
// 跨节点 kick 丢失，原连接也会在续期未命中达到阈值后按 4002 驱逐
func TestFeatureClusterRenewReplaced(t *testing.T) {
	cli, prefix := newTestRedis(t)
	opt := redisx.WithKeyPrefix(prefix)
	reg := redisx.NewRegistry(cli, opt)
	p := redisx.NewProvider(cli, opt)

	_, url, stop := startClusterHubWith(t, wskit.Config{
		ReadDeadline:            5 * time.Second,
		PingPeriod:              time.Second, // 最小值，加速续期
		RenewMismatchEvictAfter: 1,
		HandlerConcurrency:      1,
	}, "node-R", reg, p.Forwarder, wskit.Hooks{OnConnAuthn: testAuth})

	ws := dialWSQuery(t, url, "uid=u1")
	defer teardown(stop, []*websocket.Conn{ws})

	ctx := context.Background()
	waitCond(t, 5*time.Second, func() bool {
		metas, err := reg.LookupByUser(ctx, "u1")
		return err == nil && len(metas) == 1
	})

	metas, err := reg.LookupByUser(ctx, "u1")
	if err != nil || len(metas) != 1 {
		t.Fatalf("LookupByUser = %+v, err = %v", metas, err)
	}

	// 只把用户槽位指向另一条连接，保留旧 conn 键、也不发 kick：
	// 模拟新连接已在其它节点注册成功，而旧节点既没收到 kick、也没删掉旧 conn 键
	if err := cli.HSet(ctx, prefix+":user:u1", metas[0].SlotKey(), "another-conn").Err(); err != nil {
		t.Fatalf("hset user slot: %v", err)
	}

	expectCloseCode(t, ws, wskit.CloseCodeRouteMismatch)
}

// TestFeatureClusterNodeID 验证节点 ID 的设置、迁移与有连接时的不可变语义
func TestFeatureClusterNodeID(t *testing.T) {
	cli, prefix := newTestRedis(t)
	opt := redisx.WithKeyPrefix(prefix)
	reg := redisx.NewRegistry(cli, opt)
	p := redisx.NewProvider(cli, opt)

	hub, url, stop := startClusterHubWith(t, wskit.Config{ReadDeadline: 10 * time.Second},
		"n1", reg, p.Forwarder, wskit.Hooks{OnConnAuthn: testAuth})

	if got := hub.NodeID(); got != "n1" {
		t.Fatalf("NodeID = %q, want n1", got)
	}

	// 无连接时可切换，并会重新订阅转发器
	if err := hub.SetNodeID("n2"); err != nil {
		t.Fatalf("SetNodeID(n2): %v", err)
	}
	if got := hub.NodeID(); got != "n2" {
		t.Fatalf("切换后 NodeID = %q, want n2", got)
	}

	ws := dialWSQuery(t, url, "uid=u1")
	defer teardown(stop, []*websocket.Conn{ws})
	waitCond(t, 5*time.Second, func() bool {
		metas, err := reg.LookupByUser(context.Background(), "u1")
		return err == nil && len(metas) == 1 && metas[0].NodeID == "n2"
	})

	// 有活连接时切换无效
	if err := hub.SetNodeID("n3"); err == nil {
		t.Fatal("有连接时 SetNodeID 应返回错误")
	}
	if got := hub.NodeID(); got != "n2" {
		t.Fatalf("有连接时 NodeID 被改为 %q", got)
	}
}
