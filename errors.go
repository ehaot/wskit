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
