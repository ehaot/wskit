# wskit

基于 [gorilla/websocket](https://github.com/gorilla/websocket) 的 WebSocket 工具库

## 待实现 / TODO

- [ ] 每连接 worker 迁移到 Hub 全局 worker 池：消除空闲连接的常驻 worker 协程与栈内存，同时为下游 IO 提供统一并发上限；每连接队列保留，用于背压与慢消费者归因。实测相对 `HandlerConcurrency=1` 仅再省约 7KB/连接，且就绪队列方案存在丢唤醒风险，暂缓。
- [ ] 整理 `CloseWithCode` 关闭流程：确认关闭 WS 后队列中的剩余消息能否全部排空——正常关闭走排空分支，4002（路由归属失效）/ 4003（慢消费者）走强制关闭分支。
- [ ] Conn 不再存储 `http.Request`：仅保留握手阶段必要的少量字段，降低每连接内存占用。
- [ ] Conn 上的 ticker 迁移到 Hub 全局：用单个全局定时器统一驱动心跳续期，替代每连接独立 ticker。