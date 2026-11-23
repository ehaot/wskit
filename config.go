package wskit

import "time"

// config 配置项
type config struct {
	readBufferSize  int           // WebSocket 读缓冲区大小（[WithReadBufferSize]）
	writeBufferSize int           // WebSocket 写缓冲区大小（[WithWriteBufferSize]）
	readLimit       int64         // 单条消息字节上限，超限则关闭连接（[WithReadLimit]）
	readDeadline    time.Duration // 单次读超时/网络断开检测：此时间内没读到任何帧（含 PONG）即关闭连接（[WithReadDeadline]）
	pingPeriod      time.Duration // 服务端 PING 发送周期，必须小于 readDeadline；>0 启用服务端心跳，<=0 禁用并依赖客户端 PING（[WithPingPeriod]）

	renewInterval      time.Duration // 注册表续期周期（续 TTL + 僵尸自检），与 pingPeriod 共用 ticker，周期取两者较小值（[WithRenewInterval]）
	writeDeadline      time.Duration // 单次写操作的超时时间（[WithWriteDeadline]）
	sendQueueSize      int           // 每连接发送队列长度，队列满时表示对端消费过慢（[WithSendQueueSize]）
	handlerQueueSize   int           // 每连接待处理消息队列长度，队列满表示本端处理过慢（[WithHandlerQueueSize]）
	handlerQueueBytes  int64         // 每连接待处理消息累计字节上限，0 表示不限（[WithHandlerQueueBytes]）
	handlerConcurrency int           // 每连接并发消费队列的 worker 数（[WithHandlerConcurrency]）

	// renewMismatchEvictAfter 集群模式下连续多少次续期未命中后驱逐连接
	// 0 表示禁用 [WithRenewMismatchEvictAfter]
	renewMismatchEvictAfter int

	multiTabTypes map[string]struct{} // 允许多标签页多连接的客户端集合（[WithMultiTab]）
}

// enabledMultiTab 判断某客户端是否开启多标签页多连接
func (c *config) enabledMultiTab(clientType string) bool {
	_, ok := c.multiTabTypes[clientType]
	return ok
}

// defaultConfig 返回默认配置
func defaultConfig() config {
	return config{
		readBufferSize:          1024,
		writeBufferSize:         1024,
		readLimit:               512 * 1024,
		readDeadline:            60 * time.Second,
		pingPeriod:              30 * time.Second,
		renewInterval:           30 * time.Second,
		writeDeadline:           10 * time.Second,
		sendQueueSize:           256,
		handlerQueueSize:        64,
		handlerQueueBytes:       4 << 20,
		handlerConcurrency:      4,
		renewMismatchEvictAfter: 4,
	}
}
