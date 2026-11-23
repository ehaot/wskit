package wskit

import "errors"

var (
	// ErrClosed 表示 Hub 已关闭，不再接受新连接
	ErrClosed = errors.New("wskit: hub is closed")
	// ErrConnClosed 表示目标连接已关闭
	ErrConnClosed = errors.New("wskit: connection is closed")
	// ErrSendQueueFull 表示连接的发送队列已满，消息被丢弃（非阻塞写）
	ErrSendQueueFull = errors.New("wskit: send queue is full")
	// ErrConnNotFound 表示连接不存在或已不在连接池中
	ErrConnNotFound = errors.New("wskit: connection not found")
	// ErrServerStarted 表示 Server 已经启动，重复调用 Start 时返回
	ErrServerStarted = errors.New("wskit: server already started")
	// ErrServerStopped 表示 Server 已经停止，不能再启动
	ErrServerStopped = errors.New("wskit: server already stopped")
)

const (
	// CloseCodeReplaced 同一用户同一客户端槽位的连接被新连接顶替（多端登录互踢）
	CloseCodeReplaced = 4000
	// CloseCodeRemoved 连接被服务端通过 [Hub.Remove] 主动移除
	CloseCodeRemoved = 4001
	// CloseCodeRouteMismatch 集群注册表中的归属已被其他连接抢占或记录已过期，
	// 本连接连续续期未命中达到阈值后被驱逐
	CloseCodeRouteMismatch = 4002
	// CloseCodeSlowConsumer 回调队列积压超过上限，服务端主动断开慢消费者
	CloseCodeSlowConsumer = 4003
)
