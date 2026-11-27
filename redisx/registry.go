package redisx

import (
	"context"
	_ "embed"
	"errors"
	"sort"
	"strconv"
	"time"

	"gitee.com/ehaot/wskit"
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
	pipe.HSet(ctx, ck, map[string]any{
		"ConnID":     m.ConnID,
		"UserID":     m.UserID,
		"ClientType": m.ClientType,
		"TabID":      m.TabID,
		"slot":       m.SlotKey(),
		"NodeID":     m.NodeID,
		"Epoch":      strconv.FormatInt(m.Epoch, 10),
	})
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
		return nil, err
	}
	if oldConnID == "" || oldConnID == m.ConnID {
		return nil, nil
	}

	// 取旧连接的元数据
	old, ok, err := r.LookupByConnID(ctx, oldConnID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return &old, nil
}

// Unregister 在 epoch 匹配时注销连接
func (r *RedisRegistry) Unregister(ctx context.Context, connID string, epoch int64) error {
	res, err := r.unregisterConn(ctx, connID, epoch)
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

// Renew 续期，返回 epoch 是否匹配（false 表示本连接已被顶替，应关闭）
func (r *RedisRegistry) Renew(ctx context.Context, connID string, epoch int64) (bool, error) {
	res, err := r.renew(ctx, connID, epoch)
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return false, nil
		}
		return false, err
	}
	if len(res) < 2 {
		return false, nil
	}

	userId, _ := res[0].(string)
	nodeId, _ := res[1].(string)

	pipe := r.cli.Pipeline()
	if userId != "" {
		pipe.Expire(ctx, r.userKey(userId), r.connTTL)
	}
	if nodeId != "" {
		pipe.Expire(ctx, r.nodeKey(nodeId), r.connTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// LookupByUser 返回某用户的所有在线连接
func (r *RedisRegistry) LookupByUser(ctx context.Context, userID string) ([]wskit.ConnMeta, error) {
	pairs, err := r.cli.HGetAll(ctx, r.userKey(userID)).Result()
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
		uk := r.userKey(userID)
		pipe := r.cli.Pipeline()
		for slot, id := range pairs {
			if _, ok := dead[id]; ok {
				pipe.Eval(ctx, unregisterUserLua, []string{uk}, slot, id)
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
		_, _ = r.cli.SRem(ctx, r.nodeKey(nodeID), members...).Result()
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
	return metaFromHash(h), true, nil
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
		out = append(out, metaFromHash(h))
	}

	// 排序以便结果稳定（同端、同槽位、同连接 ID 归一）
	sort.Slice(out, func(i, j int) bool {
		if out[i].ClientType != out[j].ClientType {
			return out[i].ClientType < out[j].ClientType
		}
		if out[i].SlotKey() != out[j].SlotKey() {
			return out[i].SlotKey() < out[j].SlotKey()
		}
		return out[i].ConnID < out[j].ConnID
	})

	return out, missing, nil
}

// 连接元数据(ConnMeta)
func (r *RedisRegistry) connKey(connID string) string { return r.prefix + ":conn:" + connID }

// clientType -> connID ({clientType:connID})
func (r *RedisRegistry) userKey(userID string) string { return r.prefix + ":user:" + userID }

// 该节点上的 connID 集合
func (r *RedisRegistry) nodeKey(nodeID string) string { return r.prefix + ":node:" + nodeID }

func metaFromHash(h map[string]string) wskit.ConnMeta {
	epoch, _ := strconv.ParseInt(h["Epoch"], 10, 64)
	return wskit.ConnMeta{
		ConnID:     h["ConnID"],
		UserID:     h["UserID"],
		ClientType: h["ClientType"],
		TabID:      h["TabID"],
		NodeID:     h["NodeID"],
		Epoch:      epoch,
	}
}

// Lua 脚本以 go:embed 嵌入二进制
var (
	//go:embed scripts/register_user.lua
	registerUserLua string

	//go:embed scripts/unregister_conn.lua
	unregisterConnLua string

	//go:embed scripts/unregister_user.lua
	unregisterUserLua string

	//go:embed scripts/renew.lua
	renewLua string
)

var (
	registerUserScript   = redis.NewScript(registerUserLua)
	unregisterConnScript = redis.NewScript(unregisterConnLua)
	renewScript          = redis.NewScript(renewLua)
)

// 原子写入 user 索引，返回被顶替的旧 connID
func (r *RedisRegistry) registerUser(ctx context.Context, userID, slot, connID string) (string, error) {
	return registerUserScript.Run(ctx, r.cli, []string{r.userKey(userID)}, slot, connID, r.connTTLSeconds()).Text()
}

// 在 epoch 匹配时删除 conn 键，返回 {userID, slot, nodeID}
func (r *RedisRegistry) unregisterConn(ctx context.Context, connID string, epoch int64) ([]any, error) {
	return unregisterConnScript.Run(ctx, r.cli, []string{r.connKey(connID)}, strconv.FormatInt(epoch, 10)).Slice()
}

// 把清理 user 索引的命令挂到 pipeline 上，由调用方统一 Exec
func (r *RedisRegistry) unregisterUser(ctx context.Context, pipe redis.Pipeliner, userID, slot, connID string) {
	pipe.Eval(ctx, unregisterUserLua, []string{r.userKey(userID)}, slot, connID)
}

// 在 epoch 匹配时续期 conn 键，返回 {userID, nodeID}
func (r *RedisRegistry) renew(ctx context.Context, connID string, epoch int64) ([]any, error) {
	return renewScript.Run(ctx, r.cli, []string{r.connKey(connID)}, strconv.FormatInt(epoch, 10), r.connTTLSeconds()).Slice()
}

// 返回 connTTL 的秒数
func (r *RedisRegistry) connTTLSeconds() int { return int(r.connTTL / time.Second) }
