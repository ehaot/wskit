package redisx

import "time"

// redis 连接注册表
type RedisRegistry struct {
	keyPrefix string
	connTTL   time.Duration
}

var _ wskit.IConnRegistry = (*RedisRegistry)(nil)
