package wskit

import "context"

//  ConnMeta 描述一条连接在集群中的位置信息
type ConnMeta struct {
	ConnID     string // 连接唯一 ID
	UserID     string // 用户 ID（匿名连接为空）
	ClientType string // 客户端类型
	TabID      string // 标签页 ID
	NodeID     string // 所在服务器节点 ID
	Epoch      int64  // 抢占版本号（UnixNano），用于检测僵尸连接
}

// SlotKey 返回用户级唯一槽位键
func (m ConnMeta) SlotKey() string {
	if m.TabID == "" {
		return m.ClientType
	}
	return m.ClientType + multiTabSeparator + m.TabID
}

// IConnRegistry 集群模式下连接的注册表接口
type IConnRegistry interface {
	// Register 注册一条连接，返回被顶替的旧连接（如有）
	//
	// 当同一(UserID,SlotKey)已存在另一条连接时，返回旧连接信息，调用方负责向旧连接所在节点发送 kick
	Register(ctx context.Context, m ConnMeta) (evicted *ConnMeta, err error)

	// Unregister 注销一条连接
	//
	// 仅当 epoch 匹配时才删除，防止误删已被新连接顶替的同键条目
	Unregister(ctx context.Context, connID string, epoch int64) error

	// Renew 续期连接的注册信息（刷新 TTL）
	//
	// ok == false 且 err == nil 时该连接已不属于本连接，超过 [Config.RenewMismatchEvictAfter] 后驱逐连接
	Renew(ctx context.Context, connID string, epoch int64) (ok bool, err error)

	// LookupByUser 查找某用户的所有在线连接
	LookupByUser(ctx context.Context, userID string) ([]ConnMeta, error)

	// LookupByNode 查找某节点的所有连接
	LookupByNode(ctx context.Context, nodeID string) ([]ConnMeta, error)

	// LookupByConnID 按连接 ID 查找
	LookupByConnID(ctx context.Context, connID string) (ConnMeta, bool, error)
}

//  localRegistry 是 [IConnRegistry] 的单机实现
type localRegistry struct {
	hub *Hub
}

func (r *localRegistry) Register(context.Context, ConnMeta) (*ConnMeta, error) { return nil, nil }
func (r *localRegistry) Unregister(context.Context, string, int64) error       { return nil }
func (r *localRegistry) Renew(context.Context, string, int64) (bool, error)    { return true, nil }

func (r *localRegistry) LookupByUser(_ context.Context, userID string) ([]ConnMeta, error) {
	conns := r.hub.pool.getByUser(userID)
	if len(conns) == 0 {
		return nil, nil
	}
	metas := make([]ConnMeta, 0, len(conns))
	for _, c := range conns {
		metas = append(metas, c.Meta())
	}
	return metas, nil
}

func (r *localRegistry) LookupByNode(_ context.Context, nodeID string) ([]ConnMeta, error) {
	if nodeID != r.hub.nodeID {
		return nil, nil
	}
	var metas []ConnMeta
	r.hub.pool.rangeAll(func(c *Conn) bool {
		metas = append(metas, c.Meta())
		return true
	})
	return metas, nil
}

func (r *localRegistry) LookupByConnID(_ context.Context, connID string) (ConnMeta, bool, error) {
	c := r.hub.pool.get(connID)
	if c == nil {
		return ConnMeta{}, false, nil
	}
	return c.Meta(), true, nil
}
