package redisx

import (
	"context"
	_ "embed"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/ehaot/wskit"
	"github.com/redis/go-redis/v9"
)

// redis 连接注册表
type RedisRegistry struct {
	cli     redis.UniversalClient
	prefix  string
	connTTL time.Duration
}

var _ wskit.IConnRegistry = (*RedisRegistry)(nil)

// NewRegistry 创建基于 Redis 的连接注册表
func NewRegistry(c redis.UniversalClient, opts ...Option) *RedisRegistry {
	o := newOption(opts)
	return &RedisRegistry{cli: c, prefix: o.prefix, connTTL: o.connTTL}
}

// Register 注册连接，返回被顶替的旧连接(如有)
func (r *RedisRegistry) Register(ctx context.Context, m wskit.ConnMeta) (*wskit.ConnMeta, error) {
	ck := r.connKey(m.ConnID)
	nk := r.nodeKey(m.NodeID)

	pipe := r.cli.Pipeline()
	pipe.HSet(ctx, ck,
		"connId", m.ConnID,
		"userId", m.UserID,
		"clientType", m.ClientType,
		"tabId", m.TabID,
		"slot", m.SlotKey(),
		"nodeId", m.NodeID,
	)
	pipe.Expire(ctx, ck, r.connTTL)
	pipe.SAdd(ctx, nk, m.ConnID)
	pipe.Expire(ctx, nk, r.connTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	if m.UserID == "" {
		return nil, nil
	}

	oldConnID, err := r.registerUser(ctx, m.UserID, m.SlotKey(), m.ConnID)
	if err != nil && !errors.Is(err, redis.Nil) {
		// 注册失败，回滚已写入的 conn 元数据，避免留下无人认领的孤儿连接
		_ = r.cli.Del(ctx, ck).Err()
		return nil, err
	}
	if oldConnID == "" || oldConnID == m.ConnID {
		return nil, nil
	}

	// 原子读取旧连接元数据并删除其注册记录，避免查找失败时旧连接成僵尸连接
	old, err := r.takeConn(ctx, oldConnID)
	if err != nil {
		return nil, err
	}

	return old, nil
}

// Unregister 注销连接
func (r *RedisRegistry) Unregister(ctx context.Context, connID string) error {
	res, err := r.unregisterConn(ctx, connID)
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil
		}
		return err
	}
	if len(res) < 3 {
		return nil
	}

	userId, _ := res[0].(string)
	slot, _ := res[1].(string)
	nodeId, _ := res[2].(string)

	pipe := r.cli.Pipeline()
	if userId != "" && slot != "" {
		r.unregisterUser(ctx, pipe, userId, slot, connID)
	}
	if nodeId != "" {
		pipe.SRem(ctx, r.nodeKey(nodeId), connID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	return nil
}

// Renew 续期连接及其索引，并校验该连接是否仍归属本连接
//
// 返回 false 且 err == nil 表示连接已不属于本连接：
//   - userKey 中的槽位已指向其它连接（被顶替）
//   - conn 键不存在（记录丢失或已过期）
func (r *RedisRegistry) Renew(ctx context.Context, m wskit.ConnMeta) (bool, error) {
	pipe := r.cli.Pipeline()
	expireConn := pipe.Expire(ctx, r.connKey(m.ConnID), r.connTTL)
	expireNode := pipe.Expire(ctx, r.nodeKey(m.NodeID), r.connTTL)

	var ownerCmd *redis.StringCmd
	var expireUser *redis.BoolCmd
	if m.UserID != "" {
		uk := r.userKey(m.UserID)
		ownerCmd = pipe.HGet(ctx, uk, m.SlotKey())
		expireUser = pipe.Expire(ctx, uk, r.connTTL)
	}

	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return false, err
	}

	exists, err := expireConn.Result()
	if err != nil {
		return false, err
	}
	if _, err = expireNode.Result(); err != nil {
		return false, err
	}

	// conn 记录已丢失，按未命中处理
	if !exists {
		return false, nil
	}
	if ownerCmd == nil { // 匿名连接只看 conn 键
		return true, nil
	}

	switch owner, err := ownerCmd.Result(); {
	case err == nil:
		if owner != m.ConnID { // 槽位已被其它连接抢占
			return false, nil
		}
	case errors.Is(err, redis.Nil):
		// 用户索引丢失（整键过期或本连接槽位丢失），补写丢失的用户索引槽位
		healed, err := r.healUserIndex(ctx, m.UserID, m.SlotKey(), m.ConnID)
		if err != nil {
			return false, err
		}
		if healed != m.ConnID { // 补写期间槽位被其它连接抢占
			return false, nil
		}
	default:
		return false, err
	}

	if _, err = expireUser.Result(); err != nil {
		return false, err
	}
	return true, nil
}

// LookupByUser 返回某用户的所有在线连接
func (r *RedisRegistry) LookupByUser(ctx context.Context, userID string) ([]wskit.ConnMeta, error) {
	uk := r.userKey(userID)
	pairs, err := r.cli.HGetAll(ctx, uk).Result()
	if err != nil {
		return nil, err
	}
	if len(pairs) == 0 {
		return nil, nil
	}
	connIDs := make([]string, 0, len(pairs))
	for _, id := range pairs {
		connIDs = append(connIDs, id)
	}
	metas, missing, err := r.metasByConnIDs(ctx, connIDs)
	if err != nil {
		return nil, err
	}

	if len(missing) > 0 {
		dead := make(map[string]struct{}, len(missing))
		for _, id := range missing {
			dead[id] = struct{}{}
		}
		uks := []string{uk}
		pipe := r.cli.Pipeline()
		for slot, id := range pairs {
			if _, ok := dead[id]; ok {
				pipe.Eval(ctx, unregisterUserLua, uks, slot, id)
			}
		}
		_, _ = pipe.Exec(ctx)
	}

	return metas, nil
}

// LookupByNode 返回某节点上的所有连接
func (r *RedisRegistry) LookupByNode(ctx context.Context, nodeID string) ([]wskit.ConnMeta, error) {
	ids, err := r.cli.SMembers(ctx, r.nodeKey(nodeID)).Result()
	if err != nil {
		return nil, err
	}
	metas, missing, err := r.metasByConnIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		members := make([]any, len(missing))
		for i, id := range missing {
			members[i] = id
		}
		_ = r.cli.SRem(ctx, r.nodeKey(nodeID), members...).Err()
	}
	return metas, nil
}

// LookupByConnID 按连接 ID 查找
func (r *RedisRegistry) LookupByConnID(ctx context.Context, connID string) (wskit.ConnMeta, bool, error) {
	h, err := r.cli.HGetAll(ctx, r.connKey(connID)).Result()
	if err != nil {
		return wskit.ConnMeta{}, false, err
	}
	if len(h) == 0 {
		return wskit.ConnMeta{}, false, nil
	}
	return wskit.ConnMeta{
		ConnID:     h["connId"],
		UserID:     h["userId"],
		ClientType: h["clientType"],
		TabID:      h["tabId"],
		NodeID:     h["nodeId"],
	}, true, nil
}

// takeConn 原子读取并删除一条连接的元数据
func (r *RedisRegistry) takeConn(ctx context.Context, connID string) (*wskit.ConnMeta, error) {
	vals, err := takeConnScript.Run(ctx, r.cli, []string{r.connKey(connID)}).Slice()
	if err != nil {
		return nil, err
	}
	if len(vals) == 0 {
		return nil, nil
	}

	var m wskit.ConnMeta
	for i := 0; i+1 < len(vals); i += 2 {
		field, _ := vals[i].(string)
		value, _ := vals[i+1].(string)
		switch field {
		case "connId":
			m.ConnID = value
		case "userId":
			m.UserID = value
		case "clientType":
			m.ClientType = value
		case "tabId":
			m.TabID = value
		case "nodeId":
			m.NodeID = value
		}
	}
	return &m, nil
}

// 批量取连接元数据，自动跳过已过期的连接，并返回 conn 键已失效的 connID，供调用方清理索引
func (r *RedisRegistry) metasByConnIDs(ctx context.Context, connIDs []string) ([]wskit.ConnMeta, []string, error) {
	if len(connIDs) == 0 {
		return nil, nil, nil
	}
	pipe := r.cli.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(connIDs))
	for i, id := range connIDs {
		cmds[i] = pipe.HGetAll(ctx, r.connKey(id))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, nil, err
	}

	out := make([]wskit.ConnMeta, 0, len(connIDs))
	var missing []string
	for i, cmd := range cmds {
		h, err := cmd.Result()
		if err != nil {
			continue
		}
		if len(h) == 0 {
			missing = append(missing, connIDs[i])
			continue
		}
		out = append(out, wskit.ConnMeta{
			ConnID:     h["connId"],
			UserID:     h["userId"],
			ClientType: h["clientType"],
			TabID:      h["tabId"],
			NodeID:     h["nodeId"],
		})
	}

	// 排序以便结果稳定（同端、同槽位、同连接 ID 归一）
	slices.SortFunc(out, func(a, b wskit.ConnMeta) int {
		if c := strings.Compare(a.ClientType, b.ClientType); c != 0 {
			return c
		}
		if c := strings.Compare(a.TabID, b.TabID); c != 0 {
			return c
		}
		return strings.Compare(a.ConnID, b.ConnID)
	})

	return out, missing, nil
}

// 连接元数据(ConnMeta)
func (r *RedisRegistry) connKey(connID string) string { return r.prefix + ":conn:" + connID }

// clientType -> connID ({clientType:connID})
func (r *RedisRegistry) userKey(userID string) string { return r.prefix + ":user:" + userID }

// 该节点上的 connID 集合
func (r *RedisRegistry) nodeKey(nodeID string) string { return r.prefix + ":node:" + nodeID }

// Lua 脚本以 go:embed 嵌入二进制
var (
	//go:embed scripts/register_user.lua
	registerUserLua string

	//go:embed scripts/unregister_conn.lua
	unregisterConnLua string

	//go:embed scripts/unregister_user.lua
	unregisterUserLua string

	//go:embed scripts/heal_user.lua
	healUserLua string

	//go:embed scripts/take_conn.lua
	takeConnLua string
)

var (
	registerUserScript   = redis.NewScript(registerUserLua)
	unregisterConnScript = redis.NewScript(unregisterConnLua)
	healUserScript       = redis.NewScript(healUserLua)
	takeConnScript       = redis.NewScript(takeConnLua)
)

// 原子写入 user 索引，返回被顶替的旧 connID
func (r *RedisRegistry) registerUser(ctx context.Context, userID, slot, connID string) (string, error) {
	return registerUserScript.Run(ctx, r.cli, []string{r.userKey(userID)}, slot, connID, int(r.connTTL/time.Second)).Text()
}

// 用户索引槽位丢失时补写回本连接，返回补写后的最终 owner connID
func (r *RedisRegistry) healUserIndex(ctx context.Context, userID, slot, connID string) (string, error) {
	return healUserScript.Run(ctx, r.cli, []string{r.userKey(userID)}, slot, connID, int(r.connTTL/time.Second)).Text()
}

// 删除 conn 键并返回 {userID, slot, nodeID}
func (r *RedisRegistry) unregisterConn(ctx context.Context, connID string) ([]any, error) {
	return unregisterConnScript.Run(ctx, r.cli, []string{r.connKey(connID)}).Slice()
}

// 把清理 user 索引的命令挂到 pipeline 上，由调用方统一 Exec
func (r *RedisRegistry) unregisterUser(ctx context.Context, pipe redis.Pipeliner, userID, slot, connID string) {
	pipe.Eval(ctx, unregisterUserLua, []string{r.userKey(userID)}, slot, connID)
}
