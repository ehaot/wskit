package wskit

import (
	"sync"
	"sync/atomic"
)

const shardCount = 32 // 连接池的分片数，取 2 的幂便于哈希取模

// shard 连接池的一个分片，用独立读写锁降低并发争用
type shard struct {
	mu    sync.RWMutex
	conns map[string]*Conn
}

// pool 本机 WebSocket 连接池
//
// 维护两份索引：
//   - 按 ConnID 分片存储，用于按连接检索与广播遍历；
//   - 按槽位 slot 存储，用于实现「同一用户同一槽位只保留一条连接」；
//     单 tab 模式下 slot 即 ClientType，多 tab 模式下为 ClientType + TabID
type pool struct {
	shards [shardCount]*shard

	userMu sync.RWMutex
	byUser map[string]map[string]*Conn // userID -> slot -> *Conn

	n atomic.Int64
}

func newPool() *pool {
	p := &pool{byUser: make(map[string]map[string]*Conn)}
	for i := range p.shards {
		p.shards[i] = &shard{conns: make(map[string]*Conn)}
	}
	return p
}

// shardFor 用哈希函数 FNV-1a 把 ConnID 映射到分片
func (p *pool) shardFor(connID string) *shard {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(connID); i++ {
		h ^= uint64(connID[i])
		h *= prime64
	}
	return p.shards[h%shardCount]
}

// add 把连接放入连接池
//
// 已存在旧连接，则返回被顶替的旧连接，由调用方负责关闭它
func (p *pool) add(c *Conn) (old *Conn) {

}

// size 返回当前连接数
func (p *pool) size() int64 { return p.n.Load() }
