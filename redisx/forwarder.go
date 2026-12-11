package redisx

import (
	"context"
	"errors"
	"sync"

	"github.com/ehaot/wskit"
	"github.com/redis/go-redis/v9"
)

// redis 消息转发器
type RedisForwarder struct {
	cli    redis.UniversalClient
	pubsub *redis.PubSub

	prefix           string
	subscribedNodeID string // 记录 pubsub 当前订阅的 nodeID

	mu     sync.Mutex
	closed bool
}

var _ wskit.IForwarder = (*RedisForwarder)(nil)

// NewForwarder 创建基于 Redis Pub/Sub 的转发器
func NewForwarder(c redis.UniversalClient, opts ...Option) *RedisForwarder {
	o := newOption(opts)
	return &RedisForwarder{cli: c, prefix: o.prefix}
}

// Publish 将 payload 发布到目标节点的私有频道
func (f *RedisForwarder) Publish(ctx context.Context, targetNodeID string, payload []byte) error {
	return f.cli.Publish(ctx, f.nodeChannel(targetNodeID), payload).Err()
}

// Broadcast 将 payload 发布到全局广播频道
func (f *RedisForwarder) Broadcast(ctx context.Context, payload []byte) error {
	return f.cli.Publish(ctx, f.broadcastChannel(), payload).Err()
}

// Subscribe 订阅本节点的转发消息，收到后回调 handler
func (f *RedisForwarder) Subscribe(ctx context.Context, nodeID string, handler func(payload []byte)) error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return errors.New("forwarder is closed")
	}

	if f.pubsub != nil {
		// 先关闭上一次订阅，避免旧 PubSub 与其消费 goroutine 泄漏
		_ = f.pubsub.Close()
	}

	sub := f.cli.Subscribe(ctx, f.nodeChannel(nodeID), f.broadcastChannel())
	f.pubsub = sub
	f.subscribedNodeID = nodeID
	f.mu.Unlock()

	go func() { // 独立 goroutine 消费消息
		for msg := range sub.Channel() {
			handler([]byte(msg.Payload))
		}
	}()

	return nil
}

// Unsubscribe 取消对 nodeID 的订阅
func (f *RedisForwarder) Unsubscribe(_ context.Context, nodeID string) error {
	f.mu.Lock()
	if f.pubsub == nil || f.subscribedNodeID != nodeID {
		f.mu.Unlock()
		return nil
	}
	err := f.pubsub.Close()
	f.pubsub = nil
	f.subscribedNodeID = ""
	f.mu.Unlock()

	return err
}

// Close 取消订阅并释放资源
func (f *RedisForwarder) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	sub := f.pubsub
	f.pubsub = nil
	f.subscribedNodeID = ""
	f.mu.Unlock()

	if sub != nil {
		return sub.Close()
	}
	return nil
}

// 某节点的私有频道
func (f *RedisForwarder) nodeChannel(nodeID string) string {
	return f.prefix + ":channel:node:" + nodeID
}

// 全局广播频道
func (f *RedisForwarder) broadcastChannel() string { return f.prefix + ":channel:broadcast" }
