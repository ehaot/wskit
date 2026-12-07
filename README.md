# wskit

基于 [gorilla/websocket](https://github.com/gorilla/websocket) 的 WebSocket 工具库

## 待实现 / TODO

- [ ] worker 优化：降低每连接 worker 的协程与内存开销
  - [ ] 惰性 worker：队列有积压才拉起 worker，空闲退出，替代建连即预启动 `HandlerConcurrency` 个常驻 worker。
  - [ ] 每连接 worker 迁移到 Hub 全局 worker 池：消除空闲连接的常驻 worker 协程与栈内存，同时为下游 IO 提供统一并发上限；每连接队列保留，用于背压与慢消费者归因。
- [ ] 整理 `CloseWithCode` 关闭流程：确认关闭 WS 后队列中的剩余消息能否全部排空——正常关闭走排空分支，4002（路由归属失效）/ 4003（慢消费者）走强制关闭分支。
- [ ] 续期失败可能会导致日志洪泛：集群 Redis 抖动时，每条连接每个 `PingPeriod` 都会打一条 `registry renew failed` Warn，连接数大时会瞬间刷屏；需要做日志限流或采样。
- [ ] 路由表是裸 map，补上 COW 实现：当前依赖「仅在服务启动前注册路由」的约定；若需支持运行期注册，改为 `sync.Mutex` + `atomic.Pointer[map[string]Handler]` 的写时复制，读路径保持无锁。