# wskit/redisx

`wskit` 的 Redis 集群实现模块，提供 `IConnRegistry`（连接注册表）与 `IForwarder`
（跨节点消息转发）两个接口的 Redis 版本。

主模块只定义接口，不依赖任何存储或消息中间件。`redisx` 是一个可选的 `Provider`
实现：业务系统想用 Redis 就引入本模块，想用 PostgreSQL、MySQL、NATS、MQ 等，则自行
实现同样的两个接口，主模块代码无需改动。

## 安装

```bash
go get github.com/ehaot/wskit/redisx
```

本模块依赖 `github.com/redis/go-redis/v9`，`go-redis` 只存在于这里，不会进入主模块的
依赖图。

## 快速开始

```go
package main

import (
    "log"
    "net/http"
    "time"

    "github.com/ehaot/wskit"
    "github.com/ehaot/wskit/redisx"
    "github.com/redis/go-redis/v9"
)

func main() {
    // 1. Redis 客户端由业务方创建，库不接管其生命周期
    client := redis.NewClient(&redis.Options{
        Addr:     "127.0.0.1:6379",
        Password: "",
        DB:       0,
    })
    defer client.Close()

    // 2. 注册表与转发器共享同一个客户端与同一组 Option
    provider := redisx.NewProvider(client,
        redisx.WithKeyPrefix("myapp"),
        redisx.WithConnTTL(90*time.Second),
    )

    // 3. 注入 Hub：先设置唯一节点 ID，再注入转发器
    hub := wskit.New()
    if err := hub.SetNodeID("node-1"); err != nil {
        log.Fatalf("set node id: %v", err)
    }
    hub.SetRegistry(provider.Registry)
    if err := hub.SetForwarder(provider.Forwarder); err != nil { // 调用时立即订阅 node-1 的频道
        log.Fatalf("set forwarder: %v", err)
    }

    http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
        if err := hub.Upgrade(w, r); err != nil {
            log.Printf("upgrade failed: %v", err)
        }
    })
    log.Fatal(http.ListenAndServe(":8081", nil))
}
```

`redis.UniversalClient` 同时兼容单机、哨兵和 Cluster 客户端，业务按实际部署选择即可：

```go
client := redis.NewUniversalClient(&redis.UniversalOptions{
    Addrs:    []string{"127.0.0.1:6379"},
    Password: password,
    DB:       db,
})
```

## 配置项

| Option | 默认值 | 说明 |
|---|---|---|
| `WithKeyPrefix(prefix)` | `wskit` | Redis key 与 Pub/Sub 频道前缀，多个业务共用 Redis 时必须隔离 |
| `WithConnTTL(ttl)` | 90s | 连接注册信息存活时间，最小 1s |

`ConnTTL` 必须明显大于 Hub 的 `Config.PingPeriod`：每次心跳续期刷新 TTL，如果 TTL 小于
或接近心跳周期，正常连接也会被误判为过期。默认 30s 心跳配 90s TTL，可容忍两次续期丢失。

## API

| API | 说明 |
|---|---|
| `NewProvider(client, opts...) *Provider` | 聚合体，`Registry` 与 `Forwarder` 共享同一份 Option |
| `NewRegistry(client, opts...) *RedisRegistry` | 仅创建连接注册表 |
| `NewForwarder(client, opts...) *RedisForwarder` | 仅创建消息转发器 |
| `Provider.Registry` | `*RedisRegistry`，实现 `wskit.IConnRegistry` |
| `Provider.Forwarder` | `*RedisForwarder`，实现 `wskit.IForwarder` |

需要自定义时也可以分别创建，但建议使用 `NewProvider`，避免前缀或过度分散的配置：

```go
registry := redisx.NewRegistry(client, redisx.WithKeyPrefix("myapp"))
forwarder := redisx.NewForwarder(client, redisx.WithKeyPrefix("myapp"))
```

## 存储结构

所有 key 都带统一前缀，默认 `wskit`：

| key | 类型 | 内容 | 作用 |
|---|---|---|---|
| `{prefix}:conn:{connID}` | Hash | `connId`、`userId`、`clientType`、`tabId`、`slot`、`nodeId` | 单条连接的位置元数据 |
| `{prefix}:user:{userID}` | Hash | field 为连接槽位 `slot`，value 为 `connID` | 用户在线连接索引，存储用户所有端/所有 Tab 的连接ID |
| `{prefix}:node:{nodeID}` | Set | 该节点上的全部 `connID` | 节点连接集合 |

Pub/Sub 频道：

| 频道 | 用途 |
|---|---|
| `{prefix}:channel:node:{nodeID}` | 投递到指定节点的点对点消息与 kick |
| `{prefix}:channel:broadcast` | 集群广播 |

槽位 `slot` 由 `clientType` 与 `tabId` 组合而成：单 Tab 时等于客户端类型，开启多 Tab 时
每个标签页拥有独立槽位，因此同一用户索引下可以同时存在多条同端连接。

匿名连接（`UserID == ""`）只写 `conn` 与 `node` 索引，不写用户索引。

## 集群协作流程

### 注册与顶替

1. Pipeline 写入 `conn` 元数据（带 TTL）、把连接加入 `node` 集合（带 TTL）
2. 若为登录用户，执行 `register_user.lua` 原子写入用户槽位，并返回被顶替的旧 `connID`
3. 若存在旧连接，执行 `take_conn.lua` 原子读取并删除旧连接的元数据，避免“查到旧连接但
   删除失败”留下僵尸记录
4. Hub 根据返回的旧连接节点 ID，向对应节点发送 kick，让旧连接以 4000 关闭

用户索引写入失败时会回滚已写入的 `conn` 元数据，避免产生无主记录。

### 续期与自愈

每个 `PingPeriod`，每条连接调用一次 `Renew`：

- 刷新 `conn`、`node`、`user` 三个 key 的 TTL
- 校验 `user` 索引中该槽位是否仍指向当前连接
- `conn` 不存在，或槽位已被其它连接抢占 → 返回 `ok == false`
- 用户索引整体丢失或槽位丢失 → 用 `heal_user.lua` 补写（`HSETNX`，不覆盖并发写入的新连接）
- 与 Redis 通信失败 → 返回 `err != nil`，Hub 本次不驱逐连接，避免抖动误踢

Hub 对 `ok == false` 做去抖：连续未命中达到 `Config.RenewMismatchEvictAfter` 次后，以
4002 关闭连接，完成僵尸连接自清理。

### 注销与索引清理

`Unregister` 通过 `unregister_conn.lua` 原子删除 `conn` 并取回归属信息，再清理：

- `user` 索引中的槽位（仅当仍指向本连接，`unregister_user.lua`）
- `node` 集合中的成员

`LookupByUser` / `LookupByNode` 在批量读取元数据时，会自动跳过已过期的连接并顺带清理
失效索引，因此索引不会因为进程异常退出而无限膨胀。

### 消息转发

- `Publish`：发布到目标节点的私有频道
- `Broadcast`：发布到全局广播频道，接收端根据 `origin` 跳过自身
- `Subscribe`：同时订阅本节点私有频道与广播频道，独立 goroutine 消费；重复订阅会先关闭
  上一次的 PubSub，避免 goroutine 泄漏
- `Unsubscribe` / `Close`：关闭 PubSub，`Close` 幂等

Hub 在 `Hub.Close` 中等待所有连接拆除完成后才调用 `Forwarder.Close()`，避免关闭过程中
仍有连接向已关闭的转发器投递消息。

## Lua 脚本

| 脚本 | 作用 |
|---|---|
| `register_user.lua` | 原子写入用户槽位并返回被顶替的旧 `connID` |
| `take_conn.lua` | 原子读取并删除旧连接元数据 |
| `unregister_conn.lua` | 原子删除 `conn` 并返回 `{userID, slot, nodeID}` |
| `unregister_user.lua` | 仅当槽位仍指向本连接时删除，避免误删新连接 |
| `heal_user.lua` | 槽位丢失时补写，并恢复 key 的 TTL |

所有脚本只操作单个 key，因此在 Redis Cluster 下不需要 hash tag；Lua 脚本通过 `go:embed`
嵌入二进制，无需额外部署文件。

## 使用约束

- 每个节点必须设置唯一且稳定的 `SetNodeID`，否则跨节点寻址与续期归属判断都会失效
- 先调用 `SetNodeID` 再调用 `SetForwarder`：订阅会直接使用最终节点 ID，只需一次订阅；
  反过来则需要先订阅新频道再退订旧频道
- 已有连接存活时修改 `SetNodeID` 会返回错误，节点 ID 保持不变
- Redis 客户端由业务方创建、配置和关闭，库不接管连接池、超时、重试等参数
- `ConnTTL` 必须大于 `PingPeriod`，建议至少保留 2–3 个心跳周期的余量
- 多个业务共用同一个 Redis 时必须使用不同的 `WithKeyPrefix`
- 节点异常退出后，残留的注册信息依靠 TTL 自然过期；此期间对僵尸连接发送消息可能转发到
  已下线节点，属于最终一致的正常现象

## 自行实现 Provider

不依赖 Redis 时，只需实现主模块的两个接口并注入：

```go
hub := wskit.New()
hub.SetNodeID("node-1")
hub.SetRegistry(myRegistry)   // 实现 wskit.IConnRegistry
hub.SetForwarder(myForwarder) // 实现 wskit.IForwarder
```

例如用 PostgreSQL 存连接位置信息、用 NATS 或 MQ 转发消息，核心需要保证：

- `Register` 返回被顶替的旧连接信息，供 Hub 发送跨节点 kick
- `Renew` 能判断“记录是否仍属于当前连接”，这是僵尸自清理的关键
- `Subscribe` 非阻塞注册，收到消息后调用 handler
- `Close` 幂等，且在 Hub 关闭流程中被最后调用

## 示例与测试

示例位于 `examples` 模块，集群示例使用本模块：

```bash
cd examples
go run ./cluster -node node-1 -addr :8081 -redis 127.0.0.1:6379
go run ./cluster -node node-2 -addr :8082 -redis 127.0.0.1:6379
```

测试位于 `tests` 模块，未设置 `WSKIT_BENCH_REDIS_ADDR` 时会自动跳过需要 Redis 的用例：

```bash
WSKIT_BENCH_REDIS_ADDR=127.0.0.1:6379 go test ./...
```

每个用例使用独立的 key 前缀并在结束后清理，不会影响已有数据。


## License

MIT
