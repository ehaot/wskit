package wskit

import (
	"sync"
	"sync/atomic"
)

const shardCount = 32 // 连接池的分片数，取 2 的幂便于哈希取模

// shard 连接池的一个分片，用独立读写锁降低并发争用
type shard struct {
	mu    sync.RWMutex
	conns map[string]*Conn // connID -> *Conn
}

// pool 本机 WebSocket 连接池
type pool struct {
	// 按 ConnID 分片存储，用于按连接检索与广播遍历
	shards [shardCount]*shard

	userMu sync.RWMutex // byUser 读写锁

	// 按槽位 slot 存储，用于实现「同一用户同一槽位只保留一条连接」
	//
	// 单 tab 模式下 slot 即 ClientType，多 tab 模式下为 ClientType + TabID
	byUser map[string]map[string]*Conn // userID -> slot -> *Conn

	n atomic.Int64 // 连接池中连接数量
}

func newPool() *pool {
	p := &pool{byUser: make(map[string]map[string]*Conn)}
	for i := range p.shards {
		p.shards[i] = &shard{conns: make(map[string]*Conn)}
	}
	return p
}

// 把连接放入连接池
//
// 存在旧连接时，返回被顶替的旧连接，由调用方负责关闭它
func (p *pool) add(c *Conn) (evicted *Conn) {
	// 先处理用户槽位：先算出被顶替的旧连接
	if c.userID != "" {
		slot := ConnMeta{ClientType: c.clientType, TabID: c.tabID}.SlotKey()
		p.userMu.Lock()
		m := p.byUser[c.userID]
		if m == nil {
			m = make(map[string]*Conn)
			p.byUser[c.userID] = m
		}
		if old := m[slot]; old != nil && old != c {
			evicted = old
		}
		m[slot] = c
		p.userMu.Unlock()
	}

	// 用户槽位处理完并释放锁后再写 connID 分片索引
	sh := p.shardFor(c.connID)
	sh.mu.Lock()
	if _, ext := sh.conns[c.connID]; !ext {
		p.n.Add(1)
	}
	sh.conns[c.connID] = c
	sh.mu.Unlock()

	return evicted
}

// 从连接池中移出连接
func (p *pool) remove(c *Conn) {
	// 先让 ID 分片索引失效：按 ConnID 查找与投递是热路径，应尽快停止命中
	sh := p.shardFor(c.connID)
	sh.mu.Lock()
	if _, ok := sh.conns[c.connID]; ok {
		delete(sh.conns, c.connID)
		p.n.Add(-1)
	}
	sh.mu.Unlock()

	if c.userID == "" {
		return
	}

	// 再清理用户槽位
	slot := ConnMeta{ClientType: c.clientType, TabID: c.tabID}.SlotKey()
	p.userMu.Lock()
	if m, ok := p.byUser[c.userID]; ok {
		if cur, ok := m[slot]; ok && cur == c {
			delete(m, slot)
			if len(m) == 0 {
				delete(p.byUser, c.userID)
			}
		}
	}
	p.userMu.Unlock()
}

// 根据 ConnID 获取连接，未找到时返回 nil
func (p *pool) get(connID string) *Conn {
	sh := p.shardFor(connID)
	sh.mu.RLock()
	if c, ok := sh.conns[connID]; ok {
		sh.mu.RUnlock()
		return c
	}
	sh.mu.RUnlock()
	return nil
}

// 返回某用户当前的所有连接
func (p *pool) getByUser(userID string) []*Conn {
	p.userMu.RLock()
	m := p.byUser[userID]
	out := make([]*Conn, 0, len(m))
	for _, c := range m {
		out = append(out, c)
	}
	p.userMu.RUnlock()
	return out
}

// 返回某用户某客户端的全部连接(多 tab 时会有多条)
func (p *pool) getByUserClient(userID, clientType string) []*Conn {
	p.userMu.RLock()
	m := p.byUser[userID]
	out := make([]*Conn, 0, len(m))
	for _, c := range m {
		if c.clientType == clientType {
			out = append(out, c)
		}
	}
	p.userMu.RUnlock()
	return out
}

// 返回某用户某客户端的第一条连接
//
// 开启多 tab 时同一客户端可能有多条连接，此处返回第一条，未找到时返回 nil
func (p *pool) getConnByUserClient(userID, clientType string) *Conn {
	p.userMu.RLock()
	for _, c := range p.byUser[userID] {
		if c.clientType == clientType {
			p.userMu.RUnlock()
			return c
		}
	}
	p.userMu.RUnlock()
	return nil
}

// 遍历全部连接
//
// fn 返回 false 会停止遍历
func (p *pool) rangeAll(fn func(*Conn) bool) {
	if p.n.Load() == 0 {
		return
	}
	buf := make([]*Conn, 0, 64)
	for _, sh := range p.shards {
		// 为了不在持有锁的情况下回调业务代码，先对每个分片做快照再遍历
		sh.mu.RLock()
		for _, c := range sh.conns {
			buf = append(buf, c)
		}
		sh.mu.RUnlock()

		for _, c := range buf {
			if !fn(c) {
				return
			}
		}
		buf = buf[:0]
	}
}

// 返回当前连接数
func (p *pool) size() int64 { return p.n.Load() }

// 用哈希函数 FNV-1a 把 ConnID 映射到分片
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
