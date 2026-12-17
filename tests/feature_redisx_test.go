package tests

import (
	"context"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/ehaot/wskit/redisx"
)

// 本文件针对 redisx 子模块做功能测试，全部使用真实 Redis
// 未设置 WSKIT_BENCH_REDIS_ADDR 时自动 Skip；每个用例使用独立 key 前缀并在结束时清理

func mustRegister(t *testing.T, ctx context.Context, reg *redisx.RedisRegistry, m wskit.ConnMeta) *wskit.ConnMeta {
	t.Helper()
	ev, err := reg.Register(ctx, m)
	if err != nil {
		t.Fatalf("Register(%s): %v", m.ConnID, err)
	}
	return ev
}

// TestFeatureRedisRegistryLifecycle 覆盖注册、查询、续期、注销的完整生命周期
func TestFeatureRedisRegistryLifecycle(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(5*time.Second))

	meta := wskit.ConnMeta{
		ConnID: "c1", UserID: "u1", ClientType: "web", TabID: "t1", NodeID: "n1",
	}
	if ev := mustRegister(t, ctx, reg, meta); ev != nil {
		t.Fatalf("首次注册不应顶替旧连接，evicted = %+v", ev)
	}

	got, ok, err := reg.LookupByConnID(ctx, "c1")
	if err != nil || !ok {
		t.Fatalf("LookupByConnID ok=%v err=%v", ok, err)
	}
	if got != meta {
		t.Fatalf("LookupByConnID = %+v, want %+v", got, meta)
	}

	userMetas, err := reg.LookupByUser(ctx, "u1")
	if err != nil || len(userMetas) != 1 || userMetas[0].ConnID != "c1" {
		t.Fatalf("LookupByUser = %+v, err = %v", userMetas, err)
	}

	nodeMetas, err := reg.LookupByNode(ctx, "n1")
	if err != nil || len(nodeMetas) != 1 || nodeMetas[0].ConnID != "c1" {
		t.Fatalf("LookupByNode = %+v, err = %v", nodeMetas, err)
	}
	if other, err := reg.LookupByNode(ctx, "n2"); err != nil || len(other) != 0 {
		t.Fatalf("其他节点查询 = %+v, err = %v", other, err)
	}

	// TTL 必须按 WithConnTTL 设置
	ttl, err := cli.TTL(ctx, prefix+":conn:c1").Result()
	if err != nil {
		t.Fatalf("TTL: %v", err)
	}
	if ttl <= 0 || ttl > 5*time.Second {
		t.Fatalf("conn TTL = %v, want (0, 5s]", ttl)
	}

	if ok, err := reg.Renew(ctx, meta); err != nil || !ok {
		t.Fatalf("Renew = %v, %v", ok, err)
	}

	if err := reg.Unregister(ctx, "c1"); err != nil {
		t.Fatalf("Unregister: %v", err)
	}
	if _, ok, err := reg.LookupByConnID(ctx, "c1"); err != nil || ok {
		t.Fatalf("注销后 LookupByConnID ok=%v err=%v", ok, err)
	}
	if metas, err := reg.LookupByUser(ctx, "u1"); err != nil || len(metas) != 0 {
		t.Fatalf("注销后 LookupByUser = %+v, err = %v", metas, err)
	}
	if metas, err := reg.LookupByNode(ctx, "n1"); err != nil || len(metas) != 0 {
		t.Fatalf("注销后 LookupByNode = %+v, err = %v", metas, err)
	}
	// 重复注销应幂等
	if err := reg.Unregister(ctx, "c1"); err != nil {
		t.Fatalf("重复 Unregister: %v", err)
	}
}

// TestFeatureRedisRegistryEmptySlotUnregister 覆盖不区分客户端类型(ClientType 为空)时空槽位的注销清理
//
// 此时 SlotKey() 为空串，注销仍须清理 user 索引里的空槽位，否则脏数据会残留到整个 user key 过期
func TestFeatureRedisRegistryEmptySlotUnregister(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(5*time.Second))

	uk := prefix + ":user:u1"
	mustRegister(t, ctx, reg, wskit.ConnMeta{ConnID: "c1", UserID: "u1", NodeID: "n1"})
	if v, err := cli.HGet(ctx, uk, "").Result(); err != nil || v != "c1" {
		t.Fatalf("空槽位写入 = %q, err = %v", v, err)
	}

	if err := reg.Unregister(ctx, "c1"); err != nil {
		t.Fatalf("Unregister: %v", err)
	}
	if n, err := cli.HLen(ctx, uk).Result(); err != nil || n != 0 {
		t.Fatalf("注销后 user 索引残留 %d 个槽位, err = %v", n, err)
	}
}

// TestFeatureRedisRegistryEviction 覆盖同用户同槽位新连接顶替旧连接
func TestFeatureRedisRegistryEviction(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(5*time.Second))

	first := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	second := wskit.ConnMeta{ConnID: "c2", UserID: "u1", ClientType: "web", NodeID: "n2"}
	mustRegister(t, ctx, reg, first)

	ev := mustRegister(t, ctx, reg, second)
	if ev == nil {
		t.Fatal("同槽位重复注册应返回被顶替的连接")
	}
	if ev.ConnID != "c1" || ev.NodeID != "n1" {
		t.Fatalf("evicted = %+v", ev)
	}

	if _, ok, err := reg.LookupByConnID(ctx, "c1"); err != nil || ok {
		t.Fatalf("旧连接元数据应被删除，ok=%v err=%v", ok, err)
	}
	metas, err := reg.LookupByUser(ctx, "u1")
	if err != nil || len(metas) != 1 || metas[0].ConnID != "c2" {
		t.Fatalf("顶替后 LookupByUser = %+v, err = %v", metas, err)
	}

	// 同一连接重复注册（心跳重注册）不应把自己当作被顶替的旧连接
	if ev := mustRegister(t, ctx, reg, second); ev != nil {
		t.Fatalf("同一连接重复注册 evicted = %+v, want nil", ev)
	}

	// 多 tab 场景：不同 TabID 属于不同槽位，不会互相顶替
	tab1 := wskit.ConnMeta{ConnID: "c3", UserID: "u2", ClientType: "web", TabID: "t1", NodeID: "n1"}
	tab2 := wskit.ConnMeta{ConnID: "c4", UserID: "u2", ClientType: "web", TabID: "t2", NodeID: "n1"}
	mustRegister(t, ctx, reg, tab1)
	if ev := mustRegister(t, ctx, reg, tab2); ev != nil {
		t.Fatalf("不同 tab 不应顶替，evicted = %+v", ev)
	}
	if metas, err := reg.LookupByUser(ctx, "u2"); err != nil || len(metas) != 2 {
		t.Fatalf("多 tab LookupByUser = %+v, err = %v", metas, err)
	}
}

// TestFeatureRedisRegistryAnonymous 覆盖匿名连接不写用户索引
func TestFeatureRedisRegistryAnonymous(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))

	meta := wskit.ConnMeta{ConnID: "a1", ClientType: "web", NodeID: "n1"}
	if ev := mustRegister(t, ctx, reg, meta); ev != nil {
		t.Fatalf("匿名注册 evicted = %+v", ev)
	}
	if metas, err := reg.LookupByUser(ctx, ""); err != nil || len(metas) != 0 {
		t.Fatalf("匿名连接不应写入用户索引: %+v, err=%v", metas, err)
	}
	if metas, err := reg.LookupByNode(ctx, "n1"); err != nil || len(metas) != 1 || metas[0].ConnID != "a1" {
		t.Fatalf("LookupByNode = %+v, err = %v", metas, err)
	}
}

// TestFeatureRedisRegistryStaleCleanup 覆盖查询时自动清理已过期的索引项
func TestFeatureRedisRegistryStaleCleanup(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))

	meta := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	mustRegister(t, ctx, reg, meta)

	// 模拟 conn 键过期/丢失，但 user / node 索引残留
	if err := cli.Del(ctx, prefix+":conn:c1").Err(); err != nil {
		t.Fatalf("del conn key: %v", err)
	}

	if metas, err := reg.LookupByUser(ctx, "u1"); err != nil || len(metas) != 0 {
		t.Fatalf("LookupByUser = %+v, err = %v", metas, err)
	}
	if n, err := cli.HLen(ctx, prefix+":user:u1").Result(); err != nil || n != 0 {
		t.Fatalf("user 索引未清理: len=%d err=%v", n, err)
	}

	if metas, err := reg.LookupByNode(ctx, "n1"); err != nil || len(metas) != 0 {
		t.Fatalf("LookupByNode = %+v, err = %v", metas, err)
	}
	if n, err := cli.SCard(ctx, prefix+":node:n1").Result(); err != nil || n != 0 {
		t.Fatalf("node 索引未清理: len=%d err=%v", n, err)
	}
}

// TestFeatureRedisRegistryRenewAfterLoss 覆盖条目丢失后续期返回未命中
func TestFeatureRedisRegistryRenewAfterLoss(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))

	meta := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	mustRegister(t, ctx, reg, meta)
	if err := cli.Del(ctx, prefix+":conn:c1").Err(); err != nil {
		t.Fatalf("del conn key: %v", err)
	}

	ok, err := reg.Renew(ctx, meta)
	if err != nil || ok {
		t.Fatalf("Renew 丢失条目 = %v, %v; want false, nil", ok, err)
	}
}

// TestFeatureRedisRegistryRenewReplaced 覆盖用户槽位被其它连接抢占后续期返回未命中
// 即使旧连接的 conn 键仍然存在（模拟跨节点 kick 丢失），也必须能识别出已被顶替
func TestFeatureRedisRegistryRenewReplaced(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))

	meta := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	mustRegister(t, ctx, reg, meta)

	// 只把 user 槽位指向另一条连接，保留 c1 的 conn 键
	if err := cli.HSet(ctx, prefix+":user:u1", meta.SlotKey(), "c2").Err(); err != nil {
		t.Fatalf("hset user slot: %v", err)
	}

	ok, err := reg.Renew(ctx, meta)
	if err != nil || ok {
		t.Fatalf("Renew 槽位被抢占 = %v, %v; want false, nil", ok, err)
	}
}

// TestFeatureRedisRegistryRenewIndexMissing 覆盖用户索引缺失时退化为按 conn 键判定
// 索引过期不代表连接被顶替，不能据此驱逐健康连接
func TestFeatureRedisRegistryRenewIndexMissing(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))

	meta := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	mustRegister(t, ctx, reg, meta)
	if err := cli.Del(ctx, prefix+":user:u1").Err(); err != nil {
		t.Fatalf("del user key: %v", err)
	}

	if ok, err := reg.Renew(ctx, meta); err != nil || !ok {
		t.Fatalf("Renew 索引缺失 = %v, %v; want true, nil", ok, err)
	}
}

// TestFeatureRedisRegistryRenewAnonymous 覆盖匿名连接只按 conn 键是否存在判定续期
func TestFeatureRedisRegistryRenewAnonymous(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix))

	meta := wskit.ConnMeta{ConnID: "a1", ClientType: "web", NodeID: "n1"}
	mustRegister(t, ctx, reg, meta)
	if ok, err := reg.Renew(ctx, meta); err != nil || !ok {
		t.Fatalf("匿名 Renew = %v, %v; want true, nil", ok, err)
	}
	if err := cli.Del(ctx, prefix+":conn:a1").Err(); err != nil {
		t.Fatalf("del conn key: %v", err)
	}
	if ok, err := reg.Renew(ctx, meta); err != nil || ok {
		t.Fatalf("匿名 Renew 条目丢失 = %v, %v; want false, nil", ok, err)
	}
}

// TestFeatureRedisRegistryRenewHealMissingKey 覆盖用户索引整键丢失后的自愈：
// Renew 应补写回本连接槽位并恢复 TTL，LookupByUser 能重新查到该连接
func TestFeatureRedisRegistryRenewHealMissingKey(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	ttl := 5 * time.Second
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(ttl))

	meta := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	mustRegister(t, ctx, reg, meta)
	if err := cli.Del(ctx, prefix+":user:u1").Err(); err != nil {
		t.Fatalf("del user key: %v", err)
	}

	if ok, err := reg.Renew(ctx, meta); err != nil || !ok {
		t.Fatalf("索引整键丢失自愈 = %v, %v; want true, nil", ok, err)
	}

	if v, err := cli.HGet(ctx, prefix+":user:u1", meta.SlotKey()).Result(); err != nil || v != meta.ConnID {
		t.Fatalf("自愈后槽位 = %q, err = %v; want %q", v, err, meta.ConnID)
	}
	keyTTL, err := cli.TTL(ctx, prefix+":user:u1").Result()
	if err != nil {
		t.Fatalf("TTL: %v", err)
	}
	if keyTTL <= 0 || keyTTL > ttl {
		t.Fatalf("自愈后 userKey TTL = %v, want (0, %v]", keyTTL, ttl)
	}
	if metas, err := reg.LookupByUser(ctx, "u1"); err != nil || len(metas) != 1 || metas[0].ConnID != meta.ConnID {
		t.Fatalf("自愈后 LookupByUser = %+v, err = %v", metas, err)
	}
}

// TestFeatureRedisRegistryRenewHealMissingSlot 覆盖仅丢失本连接槽位的情况：
// 自愈只补回本槽位，同用户其它槽位保持不变
func TestFeatureRedisRegistryRenewHealMissingSlot(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(5*time.Second))

	web := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	app := wskit.ConnMeta{ConnID: "c2", UserID: "u1", ClientType: "app", NodeID: "n1"}
	mustRegister(t, ctx, reg, web)
	mustRegister(t, ctx, reg, app)

	// 只删除 web 槽位，模拟该字段丢失而整键与其它槽位仍在
	if err := cli.HDel(ctx, prefix+":user:u1", web.SlotKey()).Err(); err != nil {
		t.Fatalf("hdel web slot: %v", err)
	}

	if ok, err := reg.Renew(ctx, web); err != nil || !ok {
		t.Fatalf("槽位丢失自愈 = %v, %v; want true, nil", ok, err)
	}

	if v, err := cli.HGet(ctx, prefix+":user:u1", web.SlotKey()).Result(); err != nil || v != web.ConnID {
		t.Fatalf("自愈后 web 槽位 = %q, err = %v; want %q", v, err, web.ConnID)
	}
	if v, err := cli.HGet(ctx, prefix+":user:u1", app.SlotKey()).Result(); err != nil || v != app.ConnID {
		t.Fatalf("其它槽位被误改 = %q, err = %v; want %q", v, err, app.ConnID)
	}
	if metas, err := reg.LookupByUser(ctx, "u1"); err != nil || len(metas) != 2 {
		t.Fatalf("自愈后 LookupByUser = %+v, err = %v; want 2 条", metas, err)
	}
}

// TestFeatureRedisRegistryRenewHealSkipAfterConnLoss 覆盖连接记录已丢失时不执行自愈：
// 已失效的连接不得把槽位重新写回用户索引
func TestFeatureRedisRegistryRenewHealSkipAfterConnLoss(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(5*time.Second))

	meta := wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"}
	mustRegister(t, ctx, reg, meta)
	if err := cli.Del(ctx, prefix+":conn:c1", prefix+":user:u1").Err(); err != nil {
		t.Fatalf("del conn/user key: %v", err)
	}

	if ok, err := reg.Renew(ctx, meta); err != nil || ok {
		t.Fatalf("连接丢失 Renew = %v, %v; want false, nil", ok, err)
	}
	if n, err := cli.Exists(ctx, prefix+":user:u1").Result(); err != nil || n != 0 {
		t.Fatalf("连接丢失后不应重建 user 索引: exists=%d err=%v", n, err)
	}
}

// ---------------------------------------------------------------- 转发器

func drainStrings(ch chan string) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// waitPublish 反复发布直到收到期望消息，规避 Pub/Sub 订阅建立期的竞态
func waitPublish(t *testing.T, publish func(), got chan string, want string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		publish()
		select {
		case v := <-got:
			if v == want {
				return
			}
		case <-time.After(30 * time.Millisecond):
		}
	}
	t.Fatalf("未收到 Redis 转发消息 %q", want)
}

// TestFeatureRedisForwarder 覆盖私有频道投递、广播、退订与关闭
func TestFeatureRedisForwarder(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	f1 := redisx.NewForwarder(cli, redisx.WithKeyPrefix(prefix))
	f2 := redisx.NewForwarder(cli, redisx.WithKeyPrefix(prefix))
	defer func() {
		_ = f1.Close()
		_ = f2.Close()
	}()

	got := make(chan string, 64)
	h := func(payload []byte) {
		select {
		case got <- string(payload):
		default:
		}
	}

	if err := f1.Subscribe(ctx, "node-1", h); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// 私有频道定向投递
	waitPublish(t, func() { _ = f2.Publish(ctx, "node-1", []byte("hello")) }, got, "hello")
	drainStrings(got)

	// 全局广播
	waitPublish(t, func() { _ = f2.Broadcast(ctx, []byte("broadcast")) }, got, "broadcast")
	drainStrings(got)

	// 退订后不再收到
	if err := f1.Unsubscribe(ctx, "node-1"); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if err := f1.Unsubscribe(ctx, "not-subscribed"); err != nil {
		t.Fatalf("重复 Unsubscribe: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	drainStrings(got)
	_ = f2.Publish(ctx, "node-1", []byte("after-unsubscribe"))
	select {
	case v := <-got:
		t.Fatalf("退订后仍收到 %q", v)
	case <-time.After(500 * time.Millisecond):
	}

	// 重新订阅到另一个节点
	if err := f1.Subscribe(ctx, "node-2", h); err != nil {
		t.Fatalf("重新 Subscribe: %v", err)
	}
	waitPublish(t, func() { _ = f2.Publish(ctx, "node-2", []byte("again")) }, got, "again")
	drainStrings(got)

	// Close 幂等且关闭后不再投递
	if err := f1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := f1.Close(); err != nil {
		t.Fatalf("重复 Close: %v", err)
	}
	// 关闭后 Subscribe 必须返回错误，避免调用方误以为订阅成功、消息静默丢弃
	if err := f1.Subscribe(ctx, "node-3", h); err == nil {
		t.Fatal("关闭后 Subscribe 应返回错误")
	}
	_ = f2.Publish(ctx, "node-3", []byte("closed"))
	select {
	case v := <-got:
		t.Fatalf("关闭后仍收到 %q", v)
	case <-time.After(500 * time.Millisecond):
	}
}

// TestFeatureRedisForwarderResubscribe 覆盖未退订直接重新订阅：
// 旧 PubSub 应被关闭，之后只接收新节点的消息，不再收到旧节点频道内容
func TestFeatureRedisForwarderResubscribe(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()
	f := redisx.NewForwarder(cli, redisx.WithKeyPrefix(prefix))
	pub := redisx.NewForwarder(cli, redisx.WithKeyPrefix(prefix))
	defer func() {
		_ = f.Close()
		_ = pub.Close()
	}()

	got := make(chan string, 64)
	h := func(payload []byte) {
		select {
		case got <- string(payload):
		default:
		}
	}

	if err := f.Subscribe(ctx, "node-1", h); err != nil {
		t.Fatalf("首次 Subscribe: %v", err)
	}
	waitPublish(t, func() { _ = pub.Publish(ctx, "node-1", []byte("one")) }, got, "one")
	drainStrings(got)

	// 不先 Unsubscribe，直接订阅新节点
	if err := f.Subscribe(ctx, "node-2", h); err != nil {
		t.Fatalf("重新 Subscribe: %v", err)
	}
	waitPublish(t, func() { _ = pub.Publish(ctx, "node-2", []byte("two")) }, got, "two")
	drainStrings(got)

	// 旧节点频道应随旧 PubSub 一起关闭，不再投递
	_ = pub.Publish(ctx, "node-1", []byte("stale"))
	select {
	case v := <-got:
		t.Fatalf("重新订阅后仍收到旧节点消息 %q", v)
	case <-time.After(300 * time.Millisecond):
	}
}

// TestFeatureRedisOption 覆盖 TTL 下限钳制、默认 TTL 与 Provider 组装
func TestFeatureRedisOption(t *testing.T) {
	cli, prefix := newTestRedis(t)
	ctx := context.Background()

	// 小于 1s 的 TTL 会被钳制为 1s
	reg := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(200*time.Millisecond))
	mustRegister(t, ctx, reg, wskit.ConnMeta{ConnID: "c1", UserID: "u1", ClientType: "web", NodeID: "n1"})
	if n, err := cli.Exists(ctx, prefix+":conn:c1").Result(); err != nil || n != 1 {
		t.Fatalf("自定义前缀未生效: exists=%d err=%v", n, err)
	}
	ttl, err := cli.TTL(ctx, prefix+":conn:c1").Result()
	if err != nil {
		t.Fatalf("TTL: %v", err)
	}
	if ttl <= 0 || ttl > time.Second {
		t.Fatalf("钳制后 TTL = %v, want (0, 1s]", ttl)
	}

	// connTTL <= 0 时回退默认 90s
	reg2 := redisx.NewRegistry(cli, redisx.WithKeyPrefix(prefix), redisx.WithConnTTL(0))
	mustRegister(t, ctx, reg2, wskit.ConnMeta{ConnID: "c2", UserID: "u2", ClientType: "web", NodeID: "n1"})
	ttl2, err := cli.TTL(ctx, prefix+":conn:c2").Result()
	if err != nil {
		t.Fatalf("TTL c2: %v", err)
	}
	if ttl2 <= 60*time.Second || ttl2 > 90*time.Second {
		t.Fatalf("默认 TTL = %v, want (60s, 90s]", ttl2)
	}

	p := redisx.NewProvider(cli, redisx.WithKeyPrefix(prefix))
	if p.Registry == nil || p.Forwarder == nil {
		t.Fatal("NewProvider 返回了空组件")
	}
	if err := p.Forwarder.Close(); err != nil {
		t.Fatalf("Provider Forwarder Close: %v", err)
	}
}
