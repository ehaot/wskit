# wskit 基准测试结果

> 数据由 `tests/bench/` 下用例实测得到，可复现。所有结论只代表本机、同进程压测口径。
>
> 优化前后（`d46c5d0` → 当前）的关键指标对比见 [RESULTS_COMPARE.md](RESULTS_COMPARE.md)。
>
> **默认值变更（2026-12-04）**：`HandlerConcurrency` 由 4 调整为 2。本文档其余数据仍为调整前口径；
> 5000 连接独立进程实测，新默认 22.61KB 堆 + 32.01KB 栈、4 协程/连接，旧默认 23.79KB + 48.01KB、6 协程/连接。

## 1. 环境与测试参数

| 项 | 值 |
|---|---|
| Go | go1.26.5 windows/amd64 |
| CPU | 13th Gen Intel(R) Core(TM) i5-13500，逻辑核 20，GOMAXPROCS=20 |
| 时钟分辨率 | 约 0.5ms（虚拟化环境；用例单轮负载均 >10ms） |
| 压测方式 | 客户端与服务端同进程，两侧都用 gorilla/websocket |
| 消息 payload | 文本/二进制 64B；路由格式额外加 `{"route":"/bench","data":...}` 信封 |
| 并发规模 | 接收/发送 32 连接；慢 handler 8 连接；集群双节点各 16 连接 |
| 队列配置 | 吞吐用例 `HandlerQueueSize=8192`；内存用例用库默认值（Send 256 / Handler 64） |
| 动态端口 | Windows 默认 49152~65535，共 16384 个 |

运行命令：

```powershell
cd tests/bench
go test -run '^$' -bench . -benchtime=1x -count=3 -timeout 20m
go test -run 'TestParams|TestMemoryPerConnection|TestConcurrencyScaling|TestHandlerConcurrencyScaling' -v -count=1
BENCH_MAX_CONNS=10000 go test -run TestMaxConnections -v -count=1
```

## 2. 单机接收吞吐（32 连接 × 每条 1000 条，取 3 次中位数）

| 消息格式 | 处理路径 | msg/s | ns/msg | B/msg | allocs/msg |
|---|---|---:|---:|---:|---:|
| 原始文本 | `OnMessage` | 303,543 | 3,294 | 572 | 3.01 |
| 原始 JSON（无 route） | `OnMessage`（需先判信封） | 297,901 | 3,357 | 769 | 6.01 |
| 路由格式 | 路由器 + `Handle` | 293,211 | 3,411 | 969 | 11.01 |
| 二进制 | `OnBinaryMessage` | 324,490 | 3,082 | 569 | 3.01 |
| 慢 handler（200µs） | 路由 + 默认 4 worker | 56,108 | 17,725 | 974 | 11.06 |

观察：

- 四种格式吞吐基本同量级（29~32 万 msg/s），瓶颈在压测客户端 syscall 与 TCP 收发，而不是库内分发。
- JSON 消息比纯文本多 3 次分配、约 +200B；路由格式再多 5 次分配、约 +400B（信封解析 + RawMessage 拷贝 + 路由查找），但未体现为吞吐下降。
- 慢 handler 场景由每连接的 4 个 worker 并行消费，8 连接时约 5.6 万 msg/s，符合 `并发数 / 单条耗时` 的量级。

## 3. 单机发送吞吐（32 连接，取 3 次中位数）

| API | 说明 | msg/s | ns/msg | B/msg | allocs/msg |
|---|---|---:|---:|---:|---:|
| `SendConn` | 单连接发送（4000 次/轮） | 331,603 | 3,016 | 522 | 2.02 |
| `SendAll` | 本机广播（200 次/轮，每次 32 条） | 317,169 | 3,153 | 529 | 2.08 |
| `SendUser` | 同用户多 tab（32 条连接，200 次/轮） | 333,872 | 2,995 | 613 | 2.08 |
| `SendMultiConn` | 批量连接（200 次/轮，每次 32 条） | 336,672 | 2,970 | 521 | 2.04 |

| 其他功能点 | 指标 |
|---|---|
| 建连 `Upgrade` | 3,511 连接/s，约 285µs/连接，4.03MB/轮，16,390 allocs/轮 |
| 连接自定义数据 `Conn.Set/Get` | 2,600 ns/op，224B/op，3 allocs/op |

## 4. 集群模式（真实 Redis）

> 集群基准基于 `redisx`（Redis 注册表 + Pub/Sub 转发器），原内存模拟实现已移除。
>
> 环境：本机 Redis（`127.0.0.1:6379`），`-benchtime=100x`。
>
> 结果为「框架 + go-redis 编解码 + 网络 RTT + 客户端回显」口径，需与第 3 节本机数据分开解读。

| 场景 | 用例 | msg/s | ns/msg | B/msg | allocs/msg |
|---|---|---:|---:|---:|---:|
| 跨节点单发 | `BenchmarkRedisClusterSendConn` | 1,975 | 506,217 | 2,622 | 44.03 |
| 按用户发送 | `BenchmarkRedisClusterSendUser` | 6,220 | 160,767 | 2,221 | 34.84 |
| 跨节点广播 | `BenchmarkRedisClusterSendAll` | 69,435 | 14,402 | 586.5 | 3.29 |

| 注册表操作 | 用例 | ns/op | B/op | allocs/op |
|---|---|---:|---:|---:|
| 注册 + 注销 | `BenchmarkRedisRegistryRegisterUnregister` | 2,449,212 | 7,041 | 95 |
| 按连接查询 | `BenchmarkRedisRegistryLookupByConnID` | 364,160 | 726 | 18 |
| 按用户查询 | `BenchmarkRedisRegistryLookupByUser` | 886,534 | 8,203 | 185 |
| 续期 | `BenchmarkRedisRegistryRenew` | 1,159,153 | 1,222 | 30 |

- `SendConn` 每次包含「注册表查询 + PUBLISH + 客户端回显」多次 Redis 往返，因此比走全局频道的 `SendAll` 低一个量级。
- `-benchtime=100x` 下单次 `SendConn` 约 2s，整组约 5 分钟；日常回归建议 `-benchtime=20x`。

## 5. 并发扩展性

固定每条连接 1000 条原始文本消息：

| 连接数 | 消息总数 | 耗时 | 吞吐 | ns/msg |
|---:|---:|---:|---:|---:|
| 1 | 1,000 | 10.8ms | 92,525 msg/s | 10,808 |
| 4 | 4,000 | 14.6ms | 274,106 msg/s | 3,648 |
| 16 | 16,000 | 48.8ms | 327,741 msg/s | 3,051 |
| 64 | 64,000 | 200.9ms | 318,553 msg/s | 3,139 |
| 256 | 256,000 | 838.1ms | 305,457 msg/s | 3,274 |

结论：单连接受 TCP 往返/窗口限制只有约 9 万 msg/s；4 连接即接近饱和，16 连接达到峰值约 32.8 万 msg/s，之后维持 30 万左右（客户端同进程压测的 syscall 上限）。

慢 handler（200µs）× 8 连接 × 每条 100 条，调整 `HandlerConcurrency`：

| HandlerConcurrency | 耗时 | 吞吐 | ns/msg |
|---:|---:|---:|---:|
| 1 | 61.6ms | 12,985 msg/s | 77,014 |
| 4 | 16.8ms | 47,575 msg/s | 21,019 |
| 16 | 6.7ms | 118,606 msg/s | 8,431 |
| 64 | 4.0ms | 199,164 msg/s | 5,021 |

结论：慢 handler 下吞吐随 worker 数近似线性增长（1→4 约 3.7×，1→16 约 9.1×）；但 worker 是每连接独立的，64 时 8 连接会产生 512 个常驻协程，需按业务权衡。

## 6. 每连接内存（1000 连接，GC 后）

| 配置 | HeapAlloc | StackInuse | 协程 | 说明 |
|---|---:|---:|---:|---|
| bare（裸 gorilla 服务端） | 12.65 KB/连接 | 8.03 KB/连接 | 1.00 | 基线 |
| wskit 默认（队列 256/64，4 worker） | 23.41 KB/连接 | 44.38 KB/连接 | 6.00 | 框架增量约 +10.8KB 堆、+36.4KB 栈 |
| wskit 低队列（Send 32 / Handler 16 / 1 worker） | 10.45 KB/连接 | 13.06 KB/连接 | 3.00 | 默认配置的 1/4 协程、1/3 栈 |

说明：

- wskit 默认每连接 = 2 个收发协程 + 4 个 worker；帧队列 256×32B≈8KB、任务队列 64×32B≈2KB 是堆增量的主要来源。
- 低队列配置的 HeapAlloc 略低于 bare，属于 GC 采样噪声；横向比较以「协程数 / 栈」更稳定。
- 上述数值包含同进程客户端开销，只能横向比较。

## 7. 最大连接数（单进程，服务端 + 客户端同进程）

| 目标连接数 | 实际建立 | 建连耗时 | 建连速率 | HeapAlloc 增量 | 堆/连接 | 协程 |
|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | 5,000 | 3.32s | 1,505 连接/s | +116.1 MB | 23.78 KB | +30,000 |
| 10,000 | 10,000 | 10.13s | 987 连接/s | +232.2 MB | 23.77 KB | +60,000 |
| 15,000 | 15,000 | 20.79s | 721 连接/s | +348.4 MB | 23.78 KB | +90,000 |

边界与限制：

- 10,000 条连接可完整建立、采集指标并干净拆除，是本机默认配置下的稳定上限。
- 15,000 条连接同样能建立，但**拆除阶段**触发 Go runtime `program exceeds 10000-thread limit`（thread exhaustion）后进程退出；这是运行时/环境的线程上限，不是 wskit 逻辑错误。
- 同进程压测还受 Windows 16384 个动态端口限制：每建立一条客户端连接占用一个临时端口，连接数无法超过该范围。
- 生产环境服务端与客户端分离、降低每连接 worker 数或改用共享 worker 池后，理论上限会更高；建议以「10,000 连接 / 约 233MB 堆」作为当前配置的容量参考。

## 8. 功能点覆盖

| 功能点 | 用例 |
|---|---|
| 连接升级/建连 | `BenchmarkUpgrade` |
| 原始文本接收 | `BenchmarkRecvRawText` |
| 原始 JSON 接收（信封识别） | `BenchmarkRecvRawJSON` |
| 路由格式接收 | `BenchmarkRecvRouted` |
| 二进制接收 | `BenchmarkRecvBinary` |
| 慢 handler + 并发 worker | `BenchmarkRecvRoutedSlow`、`TestHandlerConcurrencyScaling` |
| 单连接发送 | `BenchmarkSendConn` |
| 广播发送 | `BenchmarkSendAll` |
| 按用户多 tab 发送 | `BenchmarkSendUserMultiTab` |
| 多连接批量发送 | `BenchmarkSendMultiConn` |
| 连接级自定义数据 | `BenchmarkConnKV` |
| 集群跨节点单发 | `BenchmarkRedisClusterSendConn` |
| 集群按用户发送 | `BenchmarkRedisClusterSendUser` |
| 集群跨节点广播 | `BenchmarkRedisClusterSendAll` |
| 每连接内存 | `TestMemoryPerConnection` |
| 最大连接数 | `TestMaxConnections` |
| 并发扩展性 | `TestConcurrencyScaling` |
| 必需参数输出 | `TestParams` |
| 与 melody：单连接执行时间/分配 | `BenchmarkCompareEcho` |
| 与 melody：并发吞吐 | `TestCompareThroughput` |
| 与 melody：每连接内存 | `TestCompareMemoryPerConnection` |
| 与 melody：最大连接数 | `TestCompareMaxConnections` |

## 9. 与 melody 对比

对比对象：`github.com/olahol/melody v1.4.0`。两边都是真实 TCP + WebSocket 握手 + 回显链路（wskit：`OnMessage` 中 `c.Send`；melody：`HandleMessage` 中 `s.Write`），负载 45 字节文本。

**单连接一问一答（2000 次）**

| 实现 | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| wskit | 43,220 | 1,288 | 8 |
| melody | 39,863 | 1,088 | 5 |

**并发吞吐（每连接 300 条，msg/s）**

| 连接数 | 1 | 4 | 16 | 64 | 128 |
|---|---:|---:|---:|---:|---:|
| wskit | 22,555 | 59,602 | 129,627 | 130,643 | 131,779 |
| melody | 22,618 | 66,703 | 123,167 | 140,233 | 137,044 |

**每连接内存（1000 连接，含同进程客户端的固定开销）**

| 实现 | 堆/连接 | 栈/连接 | 协程/连接 |
|---|---:|---:|---:|
| wskit | 21.0–23.9 KB | 37–48 KB | 6 |
| melody | 30.8 KB | 约 4.7 KB | 2 |

**最大连接数（本机，`BENCH_COMPARE_MAX_CONNS=5000`）**

| 实现 | 建立连接 | 耗时 | 速率 |
|---|---:|---:|---:|
| wskit | 5,000 | 4.53s | 1,104 conn/s |
| melody | 5,000 | 4.37s | 1,145 conn/s |

**解读**

- 单连接延迟与吞吐两者相当（差距 <10%，在噪声范围内）；melody 少 3 次分配是因为它没有信封识别与多 worker 队列。
- 内存结构不同：wskit 堆更低，但每连接 6 个协程（readPump + writePump + 4 worker）导致栈占用明显高于 melody 的 2 个协程；按总量估算 wskit 约 58–72 KB/连接，melody 约 35.5 KB/连接。这与第 3 节「低队列 + `HandlerConcurrency=1` 可降到 3 协程 / 约 24 KB」的结论一致。
- 两者都能在本机建立 5,000 条连接，建连速率接近。
- 注意：客户端与服务端同进程，吞吐受客户端 syscall 限制；栈增量在 GC 后会波动，wskit 的 37–48 KB 是区间值。melody 默认 `MaxMessageSize=512`、消息处理串行，与 wskit 的可配置并发模型不是完全对等，对比时需结合业务场景。

```powershell
go test -run '^$' -bench CompareEcho ./bench -benchtime=2000x -count=3
go test -run 'TestCompare' -v ./bench
$env:BENCH_COMPARE_MAX_CONNS='5000'; go test -run TestCompareMaxConnections -v ./bench
```

## 10. 注意事项

- **必须加 `-run '^$'` 跑基准**：`go test -bench .` 会同时执行 `TestXxx` 容量用例，既耗时又会产生上万连接。
- **时钟分辨率约 0.5ms**：单轮负载过小会出现 `elapsed=0`、`msg/s=+Inf`；bench 已按单轮 >10ms 设计。
- **TIME_WAIT**：若由客户端主动关闭，每轮连接都会占用临时端口约 2 分钟。bench 统一采用「先停服务端、再关客户端」，并把最大连接数用例改为分批 `Hub.Remove` 拆除，避免端口耗尽与线程风暴。
- **集群基准的连接配置**：`tests/bench` 已内置本机 Redis 连接（`127.0.0.1:6379`），连不上时自动 Skip；`tests` 下的集群功能测试仍读取 `WSKIT_BENCH_REDIS_ADDR` / `WSKIT_BENCH_REDIS_PASSWORD`。当前实现只支持单机/主从 Redis，不支持 Redis Cluster（Lua 会跨槽）。
- **规模参数**：`BENCH_MAX_CONNS`（默认 5000）、`BENCH_MEM_CONNS`（默认 1000）、`BENCH_COMPARE_MEM_CONNS`（默认 1000）、`BENCH_COMPARE_MAX_CONNS`（默认 1000）。
