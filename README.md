# wskit

基于 [gorilla/websocket](https://github.com/gorilla/websocket) 的 WebSocket 工具库。

`wskit` 只负责 WebSocket 本身：握手升级、连接池、心跳、消息路由与发送。监听端口交给 `net/http`、gin 等上层框架，单机与集群模式的差异通过接口注入表达。

## 特性

- **连接池** — 32 分片并发安全连接池，支持按连接 ID、用户、用户 + 客户端类型检索
- **心跳与存活检测** — 服务端按周期发送 PING，`ReadDeadline` 超时自动断开；仅 PING/PONG 续期
- **多端在线** — 同一用户可同时存在 web / app / 小程序 / 桌面端连接；默认同端单连
- **浏览器多 Tab** — 按客户端类型开启后，每个标签页可保持独立连接
- **消息路由** — 文本帧自动区分 `{route, data}` 路由格式与原始格式，`data` 延迟解析
- **多种发送** — 单连接、单用户、用户 + 端、批量、条件过滤、全量广播
- **集群能力可插拔** — 核心只定义 `IConnRegistry` / `IForwarder` 两个接口；Redis 实现放在独立子模块 `redisx`
- **僵尸连接自愈** — 注册表槽位抢占 + 跨节点 kick + TTL 续期 + 续期未命中驱逐（去抖）
- **依赖克制** — 主模块仅依赖 `gorilla/websocket`；日志通过接口注入，默认回落 `log/slog`

## 安装

```bash
go get github.com/ehaot/wskit
```

需要 Redis 集群能力时，额外引入独立模块：

```bash
go get github.com/ehaot/wskit/redisx
```

## 快速开始

### 单机模式

单机模式不需要注入任何集群依赖，Hub 内置本地注册表与空转发器。

```go
package main

import (
    "errors"
    "log"
    "net/http"
    "time"

    "github.com/ehaot/wskit"
)

func main() {
    hub := wskit.NewWithConfig(wskit.Config{
        ReadDeadline: 90 * time.Second,
        ReadLimit:    1 << 20,
    })

    // 握手前认证，返回的 userID 会写入连接
    hub.SetHooks(wskit.Hooks{
        OnConnAuthn: func(r *http.Request) (string, error) {
            uid := r.URL.Query().Get("uid")
            if uid == "" {
                return "", errors.New("missing uid")
            }
            return uid, nil
        },
        OnConnect: func(c *wskit.Conn, r *http.Request) {
            log.Printf("connected: connID=%s userID=%s", c.ConnID(), c.UserID())
        },
        OnClose: func(c *wskit.Conn) {
            log.Printf("closed: connID=%s", c.ConnID())
        },
        // 不含 route 字段的文本帧
        OnMessage: func(c *wskit.Conn, data []byte) {
            _ = c.SendText("echo: " + string(data))
        },
        // 二进制帧不参与 JSON 解析
        OnBinaryMessage: func(c *wskit.Conn, data []byte) {
            _ = c.SendBinary(data)
        },
    })

    // 路由消息
    hub.Handle("/api/echo", func(ctx *wskit.Context) {
        var in struct {
            Text string `json:"text"`
        }
        if err := ctx.Bind(&in); err != nil {
            _ = ctx.SendJSON(map[string]string{"error": err.Error()})
            return
        }
        _ = ctx.SendJSON(map[string]string{"echo": in.Text})
    })

    http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
        // Hub 不实现 http.Handler，需要显式调用 Upgrade
        if err := hub.Upgrade(w, r); err != nil {
            log.Printf("upgrade failed: %v", err)
        }
    })

    log.Fatal(http.ListenAndServe(":8080", nil))
}
```

### 客户端消息格式

```js
// 路由格式：匹配 hub.Handle 注册的 handler
ws.send(JSON.stringify({ route: "/api/echo", data: { text: "hello" } }));

// 原始格式：没有 route 字段，交给 OnMessage
ws.send("plain text");
ws.send(123);
ws.send(JSON.stringify({ a: "b" }));

// 二进制帧：绕过 JSON，交给 OnBinaryMessage
ws.send(new Uint8Array([1, 2, 3]));

// 应用层心跳：发送文本 "PING" 会收到 "PONG"
ws.send("PING");
```

`route` 是保留字段。带 `route` 但未注册的消息会交给 `OnUnrouted`，未设置该回调时静默丢弃。

### 多端与多 Tab

默认不区分客户端类型（`ClientType` 恒为空），同一用户只保留一条连接，新连接会顶掉旧连接。

需要 web / app 同时在线时，先注入客户端类型解析函数：

```go
hub.SetClientType(func(r *http.Request) string {
    return r.URL.Query().Get("client") // web / app / mini ...
})
```

需要浏览器多标签页同时在线时，再列出允许并存的客户端类型：

```go
hub.SetMultiTab("web")
```

- 列出的值必须与 `SetClientType` 的返回值一致
- 标签页 ID 默认先读 query 参数 `tab`，再读请求头 `X-Tab-ID`，可用 `SetTabID` 自定义
- 同一 `tab` 重连会顶掉自己的旧连接；未传 `tab` 时回落为同端单连
- 库不限制同一端的连接数量，防刷需要业务侧通过鉴权、限流或单用户连接上限处理

前端建议用 `sessionStorage` 保存稳定的 tab ID，刷新后复用：

```js
let tabId = sessionStorage.getItem("ws-tab-id");
if (!tabId) {
    tabId = crypto.randomUUID();
    sessionStorage.setItem("ws-tab-id", tabId);
}
const ws = new WebSocket(`ws://localhost:8080/ws?uid=u1&client=web&tab=${tabId}`);
```

### 集群模式

集群模式下，连接位置统一存入注册表，跨节点消息通过转发器投递。可以选用内置的 Redis 实现，也可以自行实现两个接口对接 PostgreSQL、NATS、MQ 等基础设施。

```go
client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
p := redisx.NewProvider(client, redisx.WithKeyPrefix("myapp"))

hub := wskit.New()
// 先设置唯一的节点 ID，再注入转发器（SetForwarder 会立即按当前 nodeID 订阅）
if err := hub.SetNodeID("node-1"); err != nil {
	log.Fatalf("set node id: %v", err)
}
hub.SetRegistry(p.Registry)
if err := hub.SetForwarder(p.Forwarder); err != nil {
	log.Fatalf("set forwarder: %v", err)
}
```

自行实现时只需满足接口：

```go
type IConnRegistry interface {
    Register(ctx context.Context, m ConnMeta) (evicted *ConnMeta, err error)
    Unregister(ctx context.Context, connID string) error
    Renew(ctx context.Context, m ConnMeta) (ok bool, err error)
    LookupByUser(ctx context.Context, userID string) ([]ConnMeta, error)
    LookupByNode(ctx context.Context, nodeID string) ([]ConnMeta, error)
    LookupByConnID(ctx context.Context, connID string) (ConnMeta, bool, error)
}

type IForwarder interface {
    Publish(ctx context.Context, targetNodeID string, payload []byte) error
    Broadcast(ctx context.Context, payload []byte) error
    Subscribe(ctx context.Context, nodeID string, handler func(payload []byte)) error
    Unsubscribe(ctx context.Context, nodeID string) error
    Close() error
}
```

集群行为：

- 连接建立时调用 `Register`，若槽位已被其它节点上的连接占用，则向该节点发送 kick
- `SetForwarder` 会立即订阅当前节点频道，订阅失败时返回错误；已有连接存活时 `SetNodeID` 返回错误且节点 ID 不变
- 每个 `PingPeriod` 调用一次 `Renew`：`err != nil` 视为通信失败不驱逐；`ok` 表示续期成功；`!ok` 表示已被顶替或记录过期，连续达到 `Config.RenewMismatchEvictAfter` 次后关闭连接
- 发送时先查本机连接池，未命中再查注册表定位节点，再通过转发器转发
- `SendAll` 先投递本机，再广播到其它节点

## API

### Hub

| 方法 | 说明 |
|---|---|
| `New() *Hub` | 使用全部默认值创建 Hub |
| `NewWithConfig(Config) *Hub` | 按配置创建 Hub，未填写或非法的字段回退默认值 |
| `hub.Upgrade(w, r) error` | 将 HTTP 请求升级为 WebSocket |
| `hub.Handle(route, handler)` | 注册路由 |
| `hub.Group(prefix) *RouteGroup` | 创建路由分组，注册时自动拼接前缀 |
| `hub.Remove(connID) error` | 主动移除本机连接，以 4001 关闭；连接不存在返回 `ErrConnNotFound` |
| `hub.Close(ctx) error` | 关闭全部连接并等待退出；ctx 不可为 nil，到期返回 `ctx.Err()`，后台清理继续 |
| `hub.Count() int64` | 本机当前连接数 |
| `hub.NodeID() string` | 当前节点 ID |
| `hub.ConnByID(connID) *Conn` | 按连接 ID 取本机连接 |
| `hub.Conns() []*Conn` | 本机全部连接的快照 |
| `hub.ConnByUserClient(uid, clientType) *Conn` | 取该用户该端的第一条连接 |
| `hub.ConnsByUserClient(uid, clientType) []*Conn` | 取该用户该端的全部连接（多 Tab） |
| `hub.ConnsByUser(uid) []*Conn` | 取该用户在本机的全部连接 |

### 发送

| 方法 | 说明 |
|---|---|
| `hub.SendConn(connID, msg)` | 按连接 ID 发送，跨节点 |
| `hub.SendUserClient(uid, clientType, msg)` | 按用户 + 客户端类型发送，跨节点，多 Tab 时全部送达 |
| `hub.SendUser(uid, msg)` | 向用户的所有在线端发送，跨节点 |
| `hub.SendMultiConn(connIDs, msg)` | 批量按连接发送 |
| `hub.SendMultiUser(uids, msg)` | 批量按用户发送 |
| `hub.SendFilter(msg, pred)` | 仅向本机满足条件的连接发送 |
| `hub.SendAll(msg)` | 向集群全部连接广播 |

单条发送失败时返回 `ErrSendQueueFull` / `ErrConnClosed` / `ErrConnNotFound` 等哨兵错误；批量发送返回聚合错误，可用 `errors.Is` 判断上述哨兵错误，用 `errors.As` 取出底层原始错误。

`Send` 返回 nil 只代表消息已进入发送队列，**不代表已经写出或客户端已收到**。

连接拆除时仍未写出的消息会通过 `OnSendAborted` 一次性交回业务：

- `failed` 是写失败的那条（可能已部分写出，重发有重复风险）
- `dropped` 是队列中从未尝试写的消息（确定没写出）

框架不保证送达，需要可靠投递时请业务侧按 `msgID` 做 ACK 与去重后重发。

### Conn

| 方法 | 说明 |
|---|---|
| `ConnID() / UserID() / ClientType() / TabID()` | 连接标识 |
| `RemoteAddr() string` | 客户端地址 |
| `IsClosing() bool` | 是否已进入关闭流程 |
| `IsSendClosed() bool` | 发送侧是否已关闭（优雅关闭排空 jobs 期间仍为 false） |
| `Set(key, val) / Get(key) / Del(key)` | 连接级自定义数据，并发安全；`Set` 传 nil 等同删除 |
| `Send(Message) error` | 放入发送队列，队列满立即返回，不阻塞；返回 nil 仅表示入队成功 |
| `SendText(string) / SendTextRaw([]byte)` | 发送文本帧 |
| `SendBinary([]byte)` | 发送二进制帧 |
| `SendJSON(any) error` | 序列化为 JSON 后发送 |
| `Close()` | 以 1000 发起优雅关闭，不等待完成 |
| `CloseWithCode(code, text)` | 以指定关闭码发起优雅关闭，不等待完成 |
| `Meta() ConnMeta` | 连接在集群中的位置信息快照 |

### Context

`Context` 内嵌 `*Conn`，只在当前 handler 同步执行期间有效，不要在 handler 返回后或子goroutine 中持有。`Data()` 返回的字节直接引用帧缓冲，禁止修改。

| 方法 | 说明 |
|---|---|
| `Route() string` | 当前匹配的路由 |
| `Data() json.RawMessage` | 原始 `data` 字段 |
| `Bind(v any) error` | 将 `data` 反序列化到 v |

### Message 构造

| 函数 | 说明 |
|---|---|
| `wskit.Text(string)` | 文本消息 |
| `wskit.TextRaw([]byte)` | 以字节切片构造文本消息 |
| `wskit.Binary([]byte)` | 二进制消息 |
| `wskit.JSON(any) (Message, error)` | 序列化为 JSON 文本消息 |

## 配置

数值型参数统一放在 `Config` 中一次性传入，零值表示使用默认值：

```go
hub := wskit.NewWithConfig(wskit.Config{
    ReadLimit:         1 << 20,
    PingPeriod:        20 * time.Second,
    ReadDeadline:      60 * time.Second,
    HandlerConcurrency: 4,
    WorkerCount:        1024,
})
```

| 字段 | 默认值 | 说明 |
|---|---|---|
| `ReadLimit` | 512 KiB | 单条消息字节上限，超限断开连接 |
| `PingPeriod` | 30s | 服务端 PING 周期，同时驱动注册表续期；必须小于 `ReadDeadline` |
| `ReadDeadline` | 60s | 读超时，只由 PING / PONG 刷新 |
| `WriteDeadline` | 10s | 单次写超时 |
| `CloseTimeout` | 10s | 优雅关闭等待 jobs 排空的上限，超时降级为强制关闭 |
| `SendQueueSize` | 256 | 每连接发送队列最大长度，按需增长至该上限 |
| `HandlerQueueSize` | 64 | 每连接待处理消息条数上限 |
| `HandlerQueueBytes` | 4 MiB | 每连接待处理消息累计字节上限，`-1` 表示只按条数限制 |
| `HandlerConcurrency` | 2 | 单连接最大并发消费 handler 槽位数，最大 64 |
| `WorkerCount` | 1024 | Hub 全局 worker 池协程数量，低于 `max(2*HandlerConcurrency, 64)` 时按该下限取值 |
| `RenewMismatchEvictAfter` | 4 | 集群连接连续续期未命中多少次后驱逐，小于 1 回退默认值 |

`PingPeriod` 小于 1s 时回退 30s；`PingPeriod >= ReadDeadline` 时自动调整为 `ReadDeadline / 2`。

`HandlerQueueBytes` 若小于 `ReadLimit`，会被抬升到 `ReadLimit`。

日志、回调、请求解析函数与集群依赖无法用字面量表达，通过 Setter 注入：

| 方法 | 默认值 | 说明 |
|---|---|---|
| `SetLogger(l)` | `slog.Default()` | 注入日志接口，`*slog.Logger` 可直接传入 |
| `SetHooks(Hooks)` | 全 nil | 注入事件回调，nil 字段不覆盖已有值 |
| `SetClientType(fn)` | 不区分（恒为空） | 解析客户端类型 |
| `SetTabID(fn)` | query `tab` → 头 `X-Tab-ID` | 解析标签页 ID，仅对开启多 Tab 的类型生效 |
| `SetMultiTab(clientTypes...)` | 关闭 | 允许并存的客户端类型 |
| `SetNodeID(id) error` | 随机 ID | 集群节点 ID，有存活连接时返回错误 |
| `SetRegistry(IConnRegistry)` | 本地注册表 | 集群连接注册表 |
| `SetForwarder(IForwarder) error` | 空转发器 | 集群消息转发器，调用时立即订阅当前 nodeID |

所有 `SetXxx` 必须在开始并发调用 `Upgrade` 之前完成，Hub 不为这些字段加锁。

传输层参数（读缓冲区、写缓冲区、`CheckOrigin`、压缩等）直接配置公开字段 `hub.Upgrader`，升级前修改即可。

## 心跳与读超时

- 服务端每个 `PingPeriod` 发送一次 PING，并执行集群续期
- `ReadDeadline` 只在收到 PING / PONG 控制帧时刷新，普通业务消息不续期
- 客户端必须响应服务端 PING（浏览器自动回 PONG），否则超过 `ReadDeadline` 会被断开
- 客户端发送文本 `"PING"` 时，服务端直接回文本 `"PONG"`，用于客户端侧探活
- 空闲连接不需要额外扫描：心跳续期 + `ReadDeadline` 超时已经覆盖

## 慢消费者与关闭行为

每条连接有独立的发送队列与处理队列。读协程不等待业务处理，所以 handler 慢不会阻塞心跳，但队列积压超过 `HandlerQueueSize` 或 `HandlerQueueBytes` 时，该连接会被按慢消费者关闭（4003）。

关闭流程按场景区分：

| 场景 | 行为 |
|---|---|
| `Conn.Close` / `CloseWithCode` / `Hub.Remove` / `Hub.Close` | 优雅：停止读取 → 排空 jobs → 排空发送队列 → 写关闭帧 |
| 同槽位连接被顶替、跨节点 kick | 只排空发送队列，不等待 jobs，随后写关闭帧 |
| 慢消费者、续期未命中驱逐 | 直接写关闭帧并丢弃积压消息 |
| 读错误、客户端主动断开 | 不写关闭帧，直接释放连接 |

`CloseTimeout` 约束优雅关闭等待 jobs 的上限，超时后转为强制关闭。`OnClose` 会在该连接的所有 handler 执行完毕后触发。

优雅关闭会排空发送队列，不会触发 `OnSendAborted`；强制关闭、慢消费者、续期未命中、读写失败等路径丢弃发送队列时，会先通过 `OnSendAborted` 交回未写出的消息，再触发 `OnClose`。

回调执行时连接已移出连接池并拒绝发送，禁止在回调中调用 `Conn.Send` 或 `Hub.SendConn`，重发应交给业务存储与后续补发链路。

## 关闭码

服务端主动断开时使用 RFC 6455 私有区间 4000–4999：

| 常量 | 值 | 含义 | 客户端建议 |
|---|---|---|---|
| `CloseCodeReplaced` | 4000 | 同用户同槽位连接被新连接顶替 | 不要立即重连，提示已在其它设备登录 |
| `CloseCodeRemoved` | 4001 | 被 `Hub.Remove` 主动移除 | 由业务决定是否重连 |
| `CloseCodeRouteMismatch` | 4002 | 集群注册表归属被抢占或记录过期，续期连续未命中 | 可重连重新注册 |
| `CloseCodeSlowConsumer` | 4003 | 处理队列积压超限 | 降低发送速率或提升处理能力后重连 |

标准码：正常关闭 1000，服务停机 1001，消息超限 1009。

## 事件回调

所有回调集中在 `Hooks` 中，未设置的字段表示不关心该事件：

| 字段 | 触发时机 |
|---|---|
| `OnConnAuthn(*http.Request) (userID, error)` | 握手前认证，返回错误时以 401 拒绝 |
| `OnConnect(*Conn, *http.Request)` | 连接建立后、读取任何消息前，在 `Upgrade` 中同步执行 |
| `OnClose(*Conn)` | 连接关闭后，此时该连接已无执行中的 handler |
| `OnMessage(*Conn, []byte)` | 收到原始文本帧 |
| `OnBinaryMessage(*Conn, []byte)` | 收到二进制帧 |
| `OnUnrouted(*Conn, string, json.RawMessage)` | 带 route 但路由未命中 |
| `OnError(*Conn, error)` | 错误上报入口：读写错误、handler / 回调 panic、集群注册/注销/转发失败、慢消费者断开；Hub 级错误时 Conn 为 nil |
| `OnSendAborted(*Conn, *Message, []Message, error)` | 连接拆除时仍有未写出的出站消息；失败消息可能已部分写出，队列消息确定未写出 |

`OnConnect` 中如需使用握手请求信息（Header、Cookie、URL 参数），应当场取出并通过`Conn.Set` 保存；回调返回后不要继续持有 `*http.Request`，也不要读取 `r.Body`。

回调与路由 handler 由全局 worker 组并发执行，同一连接的多条消息不保证顺序。

## 日志

库内只依赖接口，方法签名对齐 `slog`：

```go
type ILogger interface {
    Debug(msg string, args ...any)
    Info(msg string, args ...any)
    Warn(msg string, args ...any)
    Error(msg string, args ...any)
}
```

不注入时使用 `slog.Default()`。库内没有包级全局变量，日志器挂在 Hub 上。

错误类事件统一走 `OnError` 上报：设置了 `OnError` 时框架只回调、不再打印，避免业务侧与框架重复输出；未设置时框架自行以 Error 级别写入日志，不会静默丢弃。

## gin 集成

```go
r := gin.Default()
r.GET("/ws", func(c *gin.Context) {
    if err := hub.Upgrade(c.Writer, c.Request); err != nil {
        log.Printf("upgrade failed: %v", err)
    }
})
```

鉴权可以放在 gin 中间件里完成，再通过 `r.Context()` 传给 `OnConnAuthn`，避免重复校验。

## 示例

示例位于独立的 `examples` 模块，包含内置浏览器页面，启动后直接访问即可作为客户端。

| 示例 | 说明 | 运行 |
|---|---|---|
| `single` | 单机模式：认证、回显、路由、私聊、广播、HTTP 推送 | `cd examples && go run ./single -addr :8080` |
| `cluster` | 双节点 Redis 集群：跨节点私聊、广播、僵尸踢下线 | `cd examples && go run ./cluster -node node-1 -addr :8081` |
| `gin` | Gin 中间件鉴权 + Hub 升级 | `cd examples && go run ./gin -addr :8080` |

集群示例需要可访问的 Redis（`-redis` 指定地址，默认 `127.0.0.1:6379`），至少启动两个节点：

```bash
cd examples
go run ./cluster -node node-1 -addr :8081
go run ./cluster -node node-2 -addr :8082
```

## 测试

```bash
# 主模块
go test ./...

# 功能测试与基准测试（独立 tests 模块）
cd tests && go test ./...

# 基准测试
cd tests && go test ./bench -bench .
```

需要 Redis 的集群测试与基准测试通过环境变量控制，未设置时自动跳过：

```bash
WSKIT_BENCH_REDIS_ADDR=127.0.0.1:6379 go test ./... 
WSKIT_BENCH_REDIS_ADDR=127.0.0.1:6379 go test ./bench -bench Redis -benchtime=1x
```

每个用例使用独立的 key 前缀，结束后自动清理，不会污染已有数据。

## 待优化 / TODO

- jobs 队列按需增长：当前使用原生 channel，后续迁移到通用 `queue[T]`
- worker 池就绪队列迁移到通用 `queue[T]`：替换现有互斥锁加条件变量实现
- 写路径 syscall 数：用 net.Buffers(writev) + 自组帧批量写出
- router 是裸 map 无并发保护：修改为  atomic.Pointer 支持运行期注册路由，允许运行期 Handle 注册与分发并发


## 目录结构

```
.
├── *.go              # 主模块：Hub、Conn、路由、连接池、信封解析、接口定义
├── redisx/           # 独立子模块：Redis 版 IConnRegistry / IForwarder
├── examples/         # 独立模块：single / cluster / gin 示例
└── tests/            # 独立模块：功能测试、集群测试、基准测试、压测工具
```


## License

MIT
