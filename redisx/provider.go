package redisx

import "github.com/redis/go-redis/v9"

// Provider 集群模式下 Redis 版的连接注册表和消息转发器
type Provider struct {
	Registry  *RedisRegistry
	Forwarder *RedisForwarder
}

// NewProvider 基于同一个 Redis 客户端创建 Registry 与 Forwarder
func NewProvider(c redis.UniversalClient, opts ...Option) *Provider {
	return &Provider{
		Registry:  NewRegistry(c, opts...),
		Forwarder: NewForwarder(c, opts...),
	}
}
