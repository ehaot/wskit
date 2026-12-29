# wskit 基准测试结果

> 最后更新：2026-12-08。数据由 `tests/bench/` 与 `tests/load/` 实测得到，可复现。
>
> **阅读说明**
>
> - 第 1–10 节：客户端与服务端**同进程**，且为 `HandlerConcurrency` 旧默认（4 worker）口径；仅代表本机吞吐/分配。
> - 第 11 节：WSL2 + Docker **分容器**大规模压测（`HandlerConcurrency=1`），含 20 万连接容量与关闭流程验证。
> - 第 12 节：优化前后关键指标对比（历史快照 `d46c5d0` → `d0652ab`），原始基准日志已归档为本文表格后删除。
>
> **默认值变更（2026-12-04）**：`HandlerConcurrency` 由 4 调整为 2。旧默认实测约 23.79KB 堆 + 48.01KB 栈、6 协程/连接；新默认 5000 连接独立进程实测 22.61KB 堆 + 32.01KB 栈、4 协程/连接。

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

## 11. 大规模连接压测结论（WSL2 + Docker，2026-12-08）

> 与前文「客户端与服务端同进程」口径不同：本节服务端与客户端分容器部署，客户端各自持有独立 IP，突破单机临时端口限制。以下均为实测值，同时验证了新的关闭流程（4001/1001/4003 关闭帧送达）。

**环境**

- WSL2 Ubuntu，20 vCPU，15 GiB 内存；Docker 自定义 bridge 网络（同网段容器间不做 NAT，保留客户端源 IP）。
- 服务端容器 `--ulimit nofile=1048576`；内核 `somaxconn=65535`、`tcp_max_syn_backlog=65535`、`ip_local_port_range=1024 65535`、`tcp_tw_reuse=1`。
- 服务端配置 `HandlerConcurrency=1`、`HandlerQueueSize=64`（每连接 3 协程）。

### 11.1 最大连接数

| 指标 | 实测 |
|---|---|
| 已验证峰值 | **200,000 连接**（8 容器 × 25k） |
| 10 万连接建连 | 约 **15s**（≈6.7k conn/s） |
| 20 万连接建连 | 约 **53s**（≈3.8k conn/s，随服务端内存增长变慢） |
| 服务端协程数 | 100k → **300,005**；200k → **600,005**（3 协程/连接） |
| 心跳存活 | 10 万连接在 **75s** 时仍全在线（`ReadDeadline=60s`，PING/PONG 正常） |

框架本身没有硬性连接上限，瓶颈是 fd 与内存；按实测约 30KB/连接估算，15GiB 内存理论上限约 40–50 万连接。

### 11.2 最大并发

| 维度 | 实测 |
|---|---|
| 连接并发 | **20 万**（已验证峰值） |
| 消息处理吞吐 | **约 100 万 msg/s**（40k 连接、每连接 1 worker、noop handler；10s 处理 1017 万条，同时触发约 3 万慢消费者关闭） |
| 同进程基准吞吐（客户端同进程，受 Windows 限制） | 接收 28–30 万 msg/s，发送 30–33 万 msg/s |
| 连接数扩展性（同进程） | 4 连接 27.4 万、16 连接 32.8 万、256 连接 30.5 万 msg/s |
| 每连接 worker 并发 | 可配 1–64；200µs 慢 handler 下 conc 1/4/16/64 约 1.3/5.4/17/13.5 万 msg/s |

### 11.3 内存占用

| 场景 | 服务端内存 |
|---|---|
| 每连接（`conc=1`、队列 64/256，分容器实测） | 堆 **19–20KB** + 栈 **8–10KB** ≈ **27–30KB/连接** |
| 每连接（默认 `conc=2`，1000 连接 GC 后，见第 6 节） | 堆 22.61KB + 栈 32.01KB，4 协程/连接 |
| 10 万连接 | 堆 1.90GB + 栈 0.81–1.15GB ≈ **2.7–3.0GB** |
| 20 万连接 | 堆 4.12GB + 栈 2.02GB ≈ **6.1GB**（此时 WSL 整体占用 10GiB/15GiB，含 8 个客户端容器） |
| 全部断开并 GC 后 | 残留堆 150MB（100k）/ 299MB（200k），协程回落至 5，无连接/协程泄漏 |

### 11.4 关闭与执行时长

| 操作 | 实测 |
|---|---|
| 10 万连接全量 `Hub.Remove`（优雅关闭） | 约 **4s** 归零，全部收到 **4001**，0 个 1006 |
| 17.5 万连接全量 Remove（200k 场景，25k 已因客户端 hold 到期自行退出） | 约 **8s** 归零，全部收到 **4001** |
| 10 万连接 `Hub.Close`（SIGTERM） | 10s 关闭窗口内服务端退出，全部收到 **1001**，0 个 1006 |
| 慢消费者保护（约 3 万连接被断开） | 关闭码只有 **4003**，0 个 1006 |
| 2,000,000 条消息投递 + 客户端退出后优雅排空 | 约 **7s** 全部处理完，**0 丢失**（`received` 差值精确等于 2,000,000） |

### 11.5 结论

- 单机可稳定承载 **20 万长连接**（15GiB 内存环境实测），约 **30KB/连接**；连接上限由 fd/内存决定，框架无硬上限。
- 消息并发处理约 **100 万 msg/s** 量级；常规同进程基准 30 万 msg/s 是客户端 syscall 瓶颈。
- 建连约 4–7k conn/s，全量关闭约 2–2.5 万 conn/s；10 万~20 万规模下关闭码 100% 正确送达（4001/1001/4003 均无 1006）。
- 以上为当前 WSL 环境实测值，生产容量还取决于 CPU、内存、网卡与内核参数；提高连接数优先加内存并调大 `nofile`、`somaxconn`。

### 11.6 复现方式

`tests/load` 已增加 `/broadcast`、`/removeall` 控制端点和客户端关闭码统计（`closeCodes`），可复现上述压测：

```bash
# 交叉编译 Linux 版本
cd tests
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o load_linux ./load

# 服务端（容器内）
./load_linux -mode server -addr :9000 -conc 1 -queue 64

# 客户端（每个容器 25k 连接，各自独立 IP；-hold 期间可用 /stats 观察）
./load_linux -mode client -url ws://wsload-server:9000/ws -conns 25000 -hold 100s

# 观测与操作
curl http://127.0.0.1:9000/stats
curl 'http://127.0.0.1:9000/broadcast?size=64'
curl http://127.0.0.1:9000/removeall
```

> 注意：`-rate` 限速已按速率反推 tick 间隔并用浮点额度累计，任意 `rate`（含 <1000/s）均准确，同时保持 `rate>=1000` 时的 1ms 小批量，避免限速本身触发慢消费者保护。

## 12. 附录：优化前后基准对比（历史快照）

> 基线：`d46c5d0`（优化系列首个提交 `bdbdba1` 的父提交）；对比版本：`d0652ab`（当时的 HEAD，当前 HEAD 已继续前进）。
> 口径：同一台机器、同一次会话内先后实测，每项取 3 次运行的中位数。
> 原始输出 `bench-baseline.log`、`bench-head.log` 已在本节整理后删除，历史结论以本表为准。

### 12.1 环境与方法

| 项 | 值 |
|---|---|
| Go | go1.26.5 windows/amd64 |
| CPU | 13th Gen Intel(R) Core(TM) i5-13500（逻辑核 20，GOMAXPROCS=20） |
| Redis | 本机 WSL Docker `redis:8.8.3`，`127.0.0.1:6379` |
| 压测方式 | 客户端与服务端同进程，两侧均 gorilla/websocket；消息 payload 64B |
| 基线代码 | `git worktree add --detach .bench-baseline d46c5d0` |
| 依赖对齐 | 基线 worktree 内 `go mod tidy` 生成 go.sum；并将 go-redis 固定为 `v9.22.0` 与对比版本一致 |

执行命令（两个版本完全相同）：

```powershell
cd tests/bench
go test -run '^$' -bench '^(BenchmarkRecv|BenchmarkSend)' -benchtime=1x -count=3 -timeout 20m
go test -run '^$' -bench '^BenchmarkUpgrade$' -benchtime=1x -count=3
go test -run '^$' -bench '^BenchmarkConnKV$' -benchtime=100000x -count=3
go test -run '^TestMemoryPerConnection$' -v -count=1
$env:WSKIT_BENCH_REDIS_ADDR='127.0.0.1:6379'
go test -run '^$' -bench '^BenchmarkRedisRegistry' -benchtime=100x -count=3
```

说明：`tests` 模块的 `go.sum` 未入库（当时如此），基线 worktree 需先 `go mod tidy`；这不影响被测框架代码。

### 12.2 单机接收吞吐与分配（32 连接 × 每条 1000 条）

| 消息格式 | 版本 | msg/s | ns/msg | B/msg | allocs/msg |
|---|---|---:|---:|---:|---:|
| 原始文本 | 基线 | 296,836 | 3,369 | 569.1 | 3.007 |
| 原始文本 | 对比 | 294,093 | 3,400 | 569.3 | 3.008 |
| 原始 JSON | 基线 | 296,965 | 3,367 | 768.9 | 6.007 |
| 原始 JSON | 对比 | 295,057 | 3,389 | **569.1** | **3.007** |
| 路由格式 | 基线 | 288,538 | 3,466 | 968.8 | 11.01 |
| 路由格式 | 对比 | 292,871 | 3,414 | **841.2** | **9.009** |
| 二进制 | 基线 | 306,086 | 3,267 | 568.4 | 3.006 |
| 二进制 | 对比 | 294,787 | 3,392 | 568.6 | 3.006 |
| 慢 handler（200µs） | 基线 | 53,124 | 18,824 | 975.6 | 11.06 |
| 慢 handler（200µs） | 对比 | 51,235 | 19,518 | **850.2** | **9.092** |

结论：

- 吞吐差异均在 ±4% 内，属于同进程压测噪声，优化未带来吞吐提升。
- 分配收益集中在需要解析信封的路径：原始 JSON allocs **-50%**、B/msg **-26%**；路由格式 allocs **-18%**、B/msg **-13%**；慢 handler 路由路径同步下降。

### 12.3 单机发送吞吐与分配（32 连接）

| API | 版本 | msg/s | ns/msg | B/msg | allocs/msg |
|---|---|---:|---:|---:|---:|
| SendConn | 基线 | 301,803 | 3,313 | 521.5 | 2.021 |
| SendConn | 对比 | 296,793 | 3,369 | 521.4 | 2.019 |
| SendAll | 基线 | 321,540 | 3,110 | 528.4 | 2.076 |
| SendAll | 对比 | 312,657 | 3,198 | 520.9 | 2.013 |
| SendUser（多 tab） | 基线 | 325,859 | 3,069 | 612.9 | 2.075 |
| SendUser（多 tab） | 对比 | 314,663 | 3,178 | **528.9** | 2.044 |
| SendMultiConn | 基线 | 318,792 | 3,137 | 521.4 | 2.044 |
| SendMultiConn | 对比 | 318,201 | 3,143 | 521.4 | 2.044 |

结论：吞吐同样在噪声范围内；`SendAll` 减少约 7.5B/条，`SendUser` 多 tab 减少约 84B/条（-13.7%），`SendConn`/`SendMultiConn` 基本不变。

### 12.4 建连与连接级 API

| 指标 | 基线 | 对比 | 变化 |
|---|---:|---:|---:|
| Upgrade conn/s（中位数） | 2,917 | 2,783 | -4.6%（噪声范围内） |
| Upgrade B/op（每轮 100 连接） | 4,073,664 | 4,012,672 | -1.5% |
| Upgrade allocs/op | 16,302 | 15,334 | **-5.9%** |
| ConnKV ns/op | 82.12 | 80.30 | -2.2% |
| ConnKV B/op / allocs/op | 71.5 / 2 | 71.3 / 2 | 基本持平 |

### 12.5 每连接内存（1000 连接，GC 后）

| 配置 | 版本 | HeapAlloc | StackInuse | 协程/连接 |
|---|---|---:|---:|---:|
| bare | 基线 | 12.71 KB | 8.00 KB | 1.00 |
| bare | 对比 | 12.70 KB | 8.00 KB | 1.00 |
| wskit 默认 | 基线 | 23.15 KB | 44.22 KB | 5.98 |
| wskit 默认 | 对比 | 22.97 KB | 43.84 KB | 5.97 |
| wskit 低队列 | 基线 | 10.46 KB | 13.98 KB | 3.00 |
| wskit 低队列 | 对比 | 10.48 KB | 12.90 KB | 3.00 |

结论：默认配置堆/栈基本持平（-0.8%/-0.9%），低队列配置栈下降约 7.7%，协程数无变化。

### 12.6 Redis 注册表（真实 Redis，`-benchtime=100x`）

| 操作 | 版本 | ns/op | B/op | allocs/op |
|---|---|---:|---:|---:|
| 注册 + 注销 | 基线 | 1,085,134 | 4,330 | 93 |
| 注册 + 注销 | 对比 | **1,048,677** | **3,578** | **82** |
| 按连接查询 | 基线 | 305,366 | 726 | 18 |
| 按连接查询 | 对比 | 243,869 | 726 | 18 |
| 按用户查询 | 基线 | 660,166 | 8,203 | 185 |
| 按用户查询 | 对比 | 542,772 | 8,051 | 182 |
| 续期 | 基线 | 599,982 | 1,222 | 30 |
| 续期 | 对比 | 544,046 | 1,222 | 30 |

结论（结构性指标比耗时更稳定）：

- 注册 + 注销：B/op **-17.4%**、allocs **-11.8%**，耗时约 -3%（受 RTT 波动影响）；
- 按连接查询耗时 -20%，按用户查询约 -18%，续期约 -9%，分配基本无变化；
- Redis 微基准受 WSL/网络抖动影响较大，时间项仅供参考，建议以 B/op、allocs/op 为稳定依据。

### 12.7 总结

1. **吞吐：无显著收益**。单机接收/发送、建连、ConnKV 均在 ±4% 噪声内。
2. **分配：收益集中在信封解析与多端发送**。原始 JSON 每消息少 3 次分配、约 -200B；路由格式少 2 次分配、约 -128B；`SendUser` 多 tab 每条少约 84B。
3. **Redis 注册表：结构性收益明确**。注册+注销 B/op -17.4%、allocs -11.8%；查询耗时下降明显。
4. **内存：基本持平**。旧默认每连接约 23KB 堆 + 44KB 栈（6 协程），低队列约 10.5KB 堆 + 13KB 栈（3 协程）；新默认（2 worker）见第 6 节说明。

### 12.8 局限

- 客户端与服务端同进程，吞吐受客户端 syscall 与 Windows 动态端口限制。
- 集群跨节点发送未纳入本次对比：旧基线集群实现与当前 `redisx` 不可直接比较。
- 第 12.6 节的 Redis 数据来自更早的独立会话，与其他章节环境负载不同，请勿跨报告直接比较。
- 本次对比是历史快照，后续关闭流程重构等改动未反映在这些数字中；最新容量结论见第 11 节。

## 13. 最新三方对比：wskit vs melody vs centrifuge（2026-12-23，Docker 分容器）

> 被测代码：wskit 当前 HEAD `9221631`（out 队列已改为按需增长队列）；melody `D:\SourceCode\melody`（v1.4.0）；centrifuge `D:\SourceCode\centrifuge`（go 1.26.0 本地源码）。
> 全部服务端与客户端均为真实 TCP + 真实 WebSocket 握手 + 真实跨容器网络；服务端每个框架只启动 **1 个容器**，客户端按规模启动 **1~9 个容器**（每个容器独立源 IP，突破单机临时端口限制）。
> 本轮为单机模式（未接 Redis broker/registry）；Redis 仅存在于环境，不参与本次对比。

### 13.1 环境与统一口径

| 项 | 值 |
|---|---|
| 宿主 | WSL2 Ubuntu，20 vCPU，15 GiB 内存（`free` 可用约 14 GiB） |
| 容器 | Docker 自定义 bridge 网络；服务端/客户端独立容器，`--ulimit nofile=1048576` |
| 内核参数 | `net.core.somaxconn=65535`、`tcp_max_syn_backlog=65535`、`ip_local_port_range=1024 65535`、`tcp_tw_reuse=1` |
| 编译 | `GOOS=linux GOARCH=amd64 CGO_ENABLED=0`，Go 1.26.5，静态二进制 `scratch` 镜像 |
| 负载 | 35B 合法 JSON：`{"hello":"wskit","n":1234567890}` |
| 回显链路 | wskit：`OnMessage` 中 `c.Send`；melody：`HandleMessage` 中 `s.Write`；centrifuge：JSON 协议 `RPC method=echo`，`OnRPC` 中 `RPCReply{Data:e.Data}` |
| 客户端 | gorilla/websocket（wskit/melody 原始文本回显）；centrifuge 使用最小 JSON 协议客户端（含 connect、RPC、更新后的空命令 ping/pong 处理、按行解析批量回包） |
| 配置 | 除特别注明外均使用框架默认值：wskit `HandlerConcurrency=2`、`HandlerQueueSize=64`、`SendQueueSize=256`、`WorkerCount=1024`；melody `MessageBufferSize=256`、`ConcurrentMessageHandling=false`；centrifuge 默认配置 |
| 采集 | 服务端 `/stats`（`runtime.GC`×2 后读取 HeapAlloc/StackInuse/Sys/Goroutines/TotalAlloc/Mallocs/`rusage` CPU 秒）、`docker stats` RSS、客户端回包统计 |

压测工具源码位于 `tests/compare/`（`server/`、`client/`、`docker_lib.sh`、`run_phase1..5.sh`），可复现。

### 13.2 单连接一问一答延迟（3000 次，预热 100 次）

| 实现 | mean | p50 | p90 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|---:|
| wskit | **64.5 µs** | **61** | **77** | **113** | **142** | **244** |
| melody | 70.9 µs | 68 | 85 | 128 | 167 | 345 |
| centrifuge | 72.0 µs | 66 | 90 | 164 | 287 | 536 |

单位 µs，包含客户端写帧 + 网络往返 + 服务端回显 + 客户端读帧；wskit 单连接延迟最低，p99 比 melody 低约 12%、比 centrifuge 低约 31%。

### 13.3 持续回显吞吐（8s，pipeline=8，无错误/无丢包）

| 连接数 | wskit msg/s | melody msg/s | centrifuge msg/s |
|---:|---:|---:|---:|
| 16 | 317,190 | 319,948 | 287,961 |
| 64 | 399,255 | 414,285 | 387,418 |
| 256 | 450,411 | 524,055 | 538,471 |
| 1024 | 512,798 | 600,056 | 525,899 |
| 4096（单独轮次） | 590,932 | **696,092** | 614,936 |

- 所有轮次 `missing=0 / writeErrs=0 / readErrs=0 / closeCodes={}`，无慢消费者断开。
- 同机客户端与服务端共享 20 vCPU，单轮耗时较长且存在调度噪声：256 连接复测得到 wskit 533,616、melody 632,751、centrifuge 623,422 msg/s，趋势不变（melody 最高，centrifuge 与 wskit 接近，wskit 稳态吞吐低约 10%~18%）。
- 4096 连接高并发持续回显同样 0 错误 0 丢失，说明三者在数万级连接下均可稳定承载常规流量。

### 13.4 代码执行效率（256 连接、8s、服务端 CPU 口径）

| 实现 | qps | 服务端 CPU 秒（8s 内） | CPU µs/msg | msg / CPU 秒 | allocs/msg | B/msg |
|---|---:|---:|---:|---:|---:|---:|
| wskit | 533,616 | 67.38 s（≈8.4 核） | 15.78 | 63,366 | **2.01** | **521.5** |
| melody | **632,751** | 58.64 s（≈7.3 核） | 11.58 | 86,336 | **2.00** | **521.6** |
| centrifuge | 623,422 | 56.69 s（≈7.1 核） | **11.36** | **88,004** | 8.42 | 576.6 |

- 服务端 `TotalAlloc/Mallocs` 增量口径：wskit 与 melody 每消息均为 2 次分配、约 520B；centrifuge JSON 协议每消息 8.42 次分配、约 577B。
- 单消息 CPU 成本：centrifuge ≈ melody（约 11.4~11.6 µs/msg），wskit 约 15.8 µs/msg（高约 36%~39%），但单连接延迟最低。差异可能与 wskit 每消息经过全局 worker 池/出站队列调度有关，供进一步 profile 参考。
- 慢 handler 并发（64 连接、handler sleep 2ms、pipeline 8、8s）：wskit **49,274 msg/s**，melody 23,685 msg/s，centrifuge 23,580 msg/s。wskit 默认 `HandlerConcurrency=2`（每连接 2 路并行消费），同口径下约为另外两者（默认每连接串行）的 **2.08 倍**；三者均 0 错误。

### 13.5 每连接内存占用（200,000 连接，GC 后）

| 实现 | 堆/连接 | 栈/连接 | 协程/连接 | 服务端 RSS 总量 | RSS/连接 |
|---|---:|---:|---:|---:|---:|
| wskit | **7.67 KB** | 6.33 KB | 2.00 | **3.56 GiB** | **18.66 KB** |
| melody | 28.61 KB | 7.92 KB | 2.00 | 5.86 GiB | 30.74 KB |
| centrifuge | 12.58 KB | 12.03 KB | 2.00 | 5.90 GiB | 30.94 KB |

- 线性扩展：10k / 50k / 100k / 200k 连接时服务端 RSS 分别为 wskit 0.19 / 0.90 / 1.78 / 3.56 GiB，melody 0.30 / 1.47 / 2.94 / 5.86 GiB，centrifuge 0.31 / 1.47 / 2.91 / 5.90 GiB。
- wskit 基线另有 1024 个全局 worker 常驻协程（空载 1029 协程、约 3MB 栈），在大连接数下可忽略；每新增连接稳定 +2 协程（readPump/writePump）。
- 与 2026-12-08 的 §11 相比：旧口径（`HandlerConcurrency=1`）10 万连接堆 1.90GB + 栈 0.81~1.15GB，20 万连接堆 4.12GB + 栈 2.02GB；当前默认 `HandlerConcurrency=2` 下 10 万连接堆 0.75GB、20 万连接堆 1.50GB + 栈 1.24GB（RSS 3.56GiB），按需增长 out 队列等优化后服务端大连接内存明显下降。

### 13.6 高并发与突发峰值容灾

**默认配置**（全部连接同时瞬间写入 N 条，客户端写完后等待 10~15s 收齐回包）：

| 场景（连接数×每连接突发） | 目标消息 | wskit | melody | centrifuge |
|---|---:|---|---|---|
| 500 × 32 | 16,000 | 0 丢失 | 0 丢失 | 0 丢失 |
| 500 × 200 | 100,000 | **丢失 63.2%**，4003×313 | 0 丢失 | 0 丢失 |
| 500 × 500 | 250,000 | **丢失 87.1%**，4003×431 | **丢失 35.3%**（静默丢弃，0 断连） | 0 丢失 |
| 500 × 1000 | 500,000 | **丢失 89.0%**，仅送达 8.7%，4003×435 | **丢失 59.8%**（静默丢弃，0 断连），送达 40.2% | **0 丢失** |
| 10,000 × 50 | 500,000 | 0 丢失 | 0 丢失 | 0 丢失 |

- wskit 默认在超队列阈值时按慢消费者主动断开（4003；极端场景另有少量 1006/-1 读写错误记录），不静默丢消息但会牺牲连接；`-1` 为客户端本地读写错误（非 CloseError），不是关闭码。
- melody 输出缓冲满时调用错误处理器后静默丢弃，客户端无断连、无错误回包，只能通过回包数量发现丢失。
- centrifuge 默认在 50 万瞬时消息下全部回包，未触发断连或丢包。
- 高并发+中等峰值（10000 连接 × 50）三者均 0 丢失；说明问题集中于**单连接瞬时突发超过队列深度**。

**调大队列后的对比**（500×1000，即 50 万瞬时消息；wskit `-queue 1024 -sendq 1024`、melody `-queue 1024`、centrifuge 保持默认）：

| 实现 | 丢失率 | 断连/错误 |
|---|---:|---|
| wskit（HandlerQueueSize=1024, SendQueueSize=1024） | **0%** | 0 |
| melody（MessageBufferSize=1024） | **0%** | 0 |
| centrifuge（默认） | **0%** | 0 |

### 13.7 最大连接数与最大并发

- **最大连接数**：三个框架均实测通过 **200,000 并发长连接**（9 个客户端容器累计：10k + 2×20k + 2×25k + 4×25k；单服务端容器，`ReadDeadline=60s` 下心跳存活，GC 后连接数无丢失）。受宿主机 15GiB 总内存（服务端 + 9 个客户端容器同机）限制未继续加测到 30 万/百万，这是环境上限而非框架上限；按单连接 RSS 外推（仅服务端 15GiB 内存）：wskit 约 80 万+，melody / centrifuge 约 50 万量级。
- **最大并发处理**：各连接数下并发回显均 0 错误；慢 handler 场景 wskit 每连接默认 2 路并发（可配到 64），实测吞吐约为 melody/centrifuge 的 2.08 倍。
- **百万连接**：本机 15GiB 无法实测（仅连接本身按 18.7~30.9KB/连接计算即需 18.7~30.9GB 服务端内存，另需客户端容器内存）；wskit 每连接内存最低，同等内存下理论可承载连接数最高。

### 13.8 结论：能否超过 melody / centrifuge

| 指标 | 结论 |
|---|---|
| 支持的最大连接数 | 三者均实测 20 万；wskit 内存最低，同等内存理论连接上限最高（可超过） |
| 支持的最大并发处理 | wskit 默认每连接 2 worker，慢 handler 吞吐 2.08× melody/centrifuge（可超过）；纯连接并发三者同档 |
| 单连接执行延迟 | wskit 最快（p99 113µs vs 128 / 164µs，超过） |
| 单消息 CPU 效率 | centrifuge ≈ melody 优于 wskit（15.8µs vs 11.4~11.6µs，wskit 未超过） |
| 内存占用 | wskit 显著最优：18.66 KB/连接，200k 总 RSS 3.56GiB vs 5.86 / 5.90GiB（超过约 39%） |
| 内存分配 | wskit 2.01 allocs/521B 与 melody 持平，优于 centrifuge 的 8.42 allocs/577B |
| 吞吐量 | melody 最高（1024 连接 60 万、4096 连接近 70 万 msg/s），centrifuge 次之，wskit 低约 10%~18%（未超过） |
| 突发峰值容灾 | 默认配置 centrifuge 最优（50 万瞬时 0 丢失）；melody 静默丢包 59.8%；wskit 主动 4003 断连但默认队列下送达率仅 8.7%。wskit 队列调到 1024/1024 后 0 丢失，可追平 centrifuge；中等峰值 10k×50 三者均为 0 丢失 |

**总体**：wskit 在**内存占用、单连接延迟、慢 handler 并发度**上超过 melody/centrifuge；在**分配次数**上与 melody 持平并优于 centrifuge；在**稳态吞吐**上不及 melody/centrifuge；在**默认突发峰值容灾**上不及 centrifuge，但通过调大 `HandlerQueueSize`/`SendQueueSize` 可达到 0 丢失。若业务以突发峰值场景为主，默认队列深度偏小是主要风险点，建议按单连接突发规模显式配置队列。

### 13.9 复现方式

```powershell
# 1) 交叉编译 Linux 静态二进制
cd tests/compare
$env:CGO_ENABLED='0'; $env:GOOS='linux'; $env:GOARCH='amd64'
go build -trimpath -ldflags '-s -w' -o bin/compare-server-linux ./server
go build -trimpath -ldflags '-s -w' -o bin/compare-client-linux ./client
Remove-Item Env:CGO_ENABLED,Env:GOOS,Env:GOARCH

# 2) WSL 内构建 scratch 镜像与 bridge 网络
wsl -u root bash
mkdir -p /root/compare-build
cp /mnt/d/LYHarry/wskitnew/tests/compare/bin/compare-*-linux /root/compare-build/
printf 'FROM scratch\nCOPY compare-server-linux /compare-server\nCOPY compare-client-linux /compare-client\n' > /root/compare-build/Dockerfile
docker build -t compare-bench:latest /root/compare-build
docker network create compare-net 2>/dev/null || true

# 3) 依次运行各阶段（脚本内自动设置 sysctl、启停容器）
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase1.sh   # 延迟/吞吐/分配/慢 handler/默认突发
STAGES='10000 50000 100000 200000' bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase2.sh  # 20 万连接与内存
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase3.sh   # 突发峰值与队列调优
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase4.sh   # 服务端 CPU 效率
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase5.sh   # 4096 连接高并发持续吞吐
```

## 14. 全局 worker 池 vs 单 Conn worker A/B 实测（2026-12-24）

> 问题：结合第 13 节结果，是否应把全局 worker 池还原为此前的「每连接固定 worker」模型？如果还原，吞吐能否超过 melody/centrifuge，其他指标是否退化？
> 结论先行：**不建议现在把默认实现还原为单 Conn worker**。单 Conn worker 只带来约 **12.5%~13.3%** 稳态吞吐提升和 **14%~19%** CPU/消息下降，仍未超过 melody、与 centrifuge 基本持平；但大连接内存多 **~30%**（20 万连接 RSS 3.56→4.61 GiB）、建连 CPU 多 **~52%**、默认小队列突发容灾更差。全局 worker 池是 wskit「低内存/高连接密度」核心优势的组成部分，不应为有限吞吐收益回退。

### 14.1 A/B 变体构造与测试口径

- 基线：当前 HEAD `9221631`（全局 worker 池 + 按需增长 out 队列）。
- 单 Conn worker 变体：在同一 HEAD 上通过 [variant_connworker.patch](file:///D:/LYHarry/wskitnew/tests/compare/variant_connworker.patch) 仅替换消息消费调度：
  - 删除 `workers.go` / `Hub.workers` / `Conn.active` / `Conn.pending`；
  - 连接建立后（`OnConnect` 之后、`readPump` 之前）启动 `HandlerConcurrency`（默认 2）个常驻 `runWorker` 协程消费 `c.jobs`；
  - `enqueue` 直接写 jobs，不再申请全局槽位与入队全局就绪队列；
  - 关闭排空由 `c.pending.Wait()` 改为 `c.workers.Wait()`；
  - 保留当前 HEAD 的按需增长 out 队列、关闭流程、信封零拷贝解析等全部其他优化。
- 变体通过临时 git worktree + `go.connworker.mod` 替换模块编译为独立 `/compare-server-conn` 二进制，两个服务端同时打进同一个压测镜像（`docker_lib.sh` 支持 `wskit` 与 `wskit-conn`）。
- 重复性说明：本机同机跑服务端 + 客户端且为共享 20 vCPU VM，单轮波动可达 ±30%（首轮 A/B 甚至出现 +51% 的假象）。因此吞吐/CPU 采用 **3 轮交替顺序**（每轮 6s、pipeline 8）取中位数；延迟与突发采用 3 轮交替重复；内存采用同阶段独立测得。所有轮次 `missing=0 / writeErrs=0 / readErrs=0`。

### 14.2 稳态吞吐与 CPU/消息（3 轮交替中位数，范围见括号）

| 实现 | 256 连接 qps | 256 CPU µs/msg | 1024 连接 qps | 1024 CPU µs/msg | allocs/msg |
|---|---:|---:|---:|---:|---:|
| wskit 全局 worker | 446,792 (446,098~483,671) | 18.42 | 487,345 (485,338~493,499) | 17.94 | 2.01~2.03 |
| wskit 单 Conn worker | 502,445 (496,150~548,766) | 15.09 | 552,256 (548,204~553,364) | 15.46 | 2.01~2.03 |
| melody | **526,887** (526,748~558,207) | **13.65** | **608,937** (604,545~616,059) | **13.34** | 2.01~2.02 |
| centrifuge | 522,370 (513,772~528,455) | 13.61 | 537,678 (536,248~538,768) | 14.99 | 8.41~8.42 |

- **单 Conn vs 全局**：256 连接吞吐 **+12.5%**、CPU/消息 **-18.1%**；1024 连接吞吐 **+13.3%**、CPU/消息 **-13.8%**；分配次数/字节数基本不变（2 次、~520B/msg）。
- **对 melody**：单 Conn 仍低 **4.6%（256）/ 9.3%（1024）**，CPU/消息仍高约 10%~16%，**没有超过 melody**。
- **对 centrifuge**：单 Conn 256 低 3.8%、1024 高 2.7%，处于噪声级别，**只能算基本持平/互有胜负，不能稳定超过**；分配次数仍明显优于 centrifuge（2.01 vs 8.42 allocs/msg）。
- 慢 handler 并发（64 连接、2ms、6s，四路同轮）：全局 50,939 msg/s、单 Conn 50,867 msg/s、melody 23,407、centrifuge 23,177；两者均保持约 **2.18×** melody/centrifuge，无差异（都仍是每连接 2 路并行）。
- 单连接延迟 3 轮交替中位数：全局 p50 76µs / p99 269µs / mean 92.2µs；单 Conn p50 70µs / p99 207µs / mean 79.8µs；单 Conn 略优但 VM 噪声大，只能认为**同档无退化**。

### 14.3 大连接内存与建连开销（每阶段独立服务端，GC 后）

| 连接数 | 全局 RSS | 单 Conn RSS | 单 Conn 增幅 |
|---:|---:|---:|---:|
| 10,000 | 194.3 MiB | 244.5 MiB | +25.8% |
| 50,000 | 919.1 MiB | 1,157 MiB | +25.9% |
| 100,000 | 1.781 GiB | 2.291 GiB | +28.6% |
| 200,000 | 3.556 GiB | 4.614 GiB | **+29.8%（+1.06 GiB）** |

200,000 连接明细（GC 后）：

| 实现 | 堆/连接 | 栈/连接 | 协程/连接 | 服务端总协程 | RSS/连接 | 建连累计 CPU（200k） |
|---|---:|---:|---:|---:|---:|---:|
| 全局 worker | 7.66 KB | 6.33 KB | 2.00 | 401,029 | **18.64 KB** | 89.5 s |
| 单 Conn worker | 8.84 KB | 10.40 KB | **4.00** | 800,005 | 24.19 KB | 136.1 s（**+52.0%**） |
| 差异 | +1.18 KB | +4.07 KB | +2.00 | +399k | **+5.55 KB（+29.8%）** | +46.5 s |

- 单 Conn worker 在 200k 连接下额外常驻 **40 万个 worker 协程**（每连接固定 2 个，不因空闲退出），栈内存从 1.24GB 涨到 2.03GB，是 RSS 增加主因；堆也因 80 万协程相关对象增加约 229MB。
- 建连阶段 CPU 从 89.5s 涨至 136.1s（+52%），大量小连接启动场景建连成本明显升高。
- 低连接数空载基线反过来是单 Conn 更省：0 连接时全局 1029 协程 / 堆 1.29MB + 栈 2.91MB / Sys 18.1MB，单 Conn 5 协程 / 堆 0.69MB + 栈 0.88MB / Sys 13.6MB（全局 `WorkerCount=1024` 常驻协程）。交叉点在约 512 条连接（`2N+1029` vs `4N+5`）。
- 按单服务端 15.45 GiB 内存外推理论上限：全局约 87 万连接，单 Conn 约 67 万连接，**连接密度下降约 23%**。

### 14.4 突发峰值容灾（3 轮交替中位数，默认队列 64/256，500 连接）

| 场景 | 全局 worker | 单 Conn worker |
|---|---|---|
| 500 × 200（10 万瞬时） | 丢失 66.2%，完成回包中位 33,542，4003 断连中位 339 | **丢失 83.7%**，完成回包中位 15,756，4003 断连中位 420 |
| 500 × 500（25 万瞬时） | 丢失 83.1%，完成回包中位 39,943，4003 断连中位 419 | **丢失 93.5%**，完成回包中位 14,267，4003 断连中位 465 |
| 队列调大 1024/1024 后 500 × 1000（50 万瞬时） | **0 丢失、0 断连** | **0 丢失、0 断连** |

- 默认小队列下，单 Conn worker 的突发丢失/断连反而比全局 worker **更严重**（每连接常驻 2 worker 同时争抢调度，瞬时突发时连接被 4003 关闭更多、完成回包更少）；并未通过还原 worker 模型改善峰值容灾。
- 调大队列到 1024 后两者均为 0 丢失 0 断连，说明突发容灾的决定因素是**队列深度**（与 §13 结论一致），不是 worker 模型。

### 14.5 结论与建议

1. **不建议把默认实现还原为单 Conn worker**：相对全局 worker 的真实稳态收益仅为吞吐 **+12.5%~13.3%**、CPU/消息 **-14%~-18%**；吞吐仍低于 melody（-4.6%~-9.3%），与 centrifuge 仅打平（±3%），没有形成超越优势。
2. **其他指标明确退化**：大连接 RSS **+29.8%**（20 万连接 3.56→4.61 GiB）、每连接协程 2→4、栈 +64%、建连 CPU +52%、15GiB 连接密度 -23%；默认队列突发丢失率更高（500×200 66%→84%）；延迟与慢 handler 并发无明显变化；分配次数不变。
3. wskit 相对 melody/centrifuge 的核心差异化优势仍是**内存与高连接密度**；为 13% 吞吐牺牲 30% 常驻内存，方向与优势相反，收益/代价不划算。
4. 后续若确实想继续提升吞吐，建议保留全局 worker 池作为默认，优先针对全局池的锁/唤醒开销做 profile 或考虑按 CPU 分片等低内存方案，而不是回退到每连接 2 个常驻协程；若未来要支持单 Conn worker，应作为**可选配置**并采用按需拉起/空闲回收（弹性 worker）以消除大连接常驻内存代价，且需重新验证突发场景。当前测试数据不支持将单 Conn worker 设为默认。

### 14.6 复现方式

```bash
# 在仓库根目录创建临时 worktree 并应用单 Conn worker 补丁（补丁只改 worker 调度）
git worktree add --detach .tmp_connworker HEAD
git -C .tmp_connworker apply tests/compare/variant_connworker.patch

# Windows 交叉编译变体服务端（go.connworker.mod 已将 wskit 指向 .tmp_connworker）
cd tests/compare
$env:CGO_ENABLED='0'; $env:GOOS='linux'; $env:GOARCH='amd64'
go build "-modfile=go.connworker.mod" -trimpath -ldflags '-s -w' -o bin/compare-server-conn-linux ./server
Remove-Item Env:CGO_ENABLED,Env:GOOS,Env:GOARCH

# 重建镜像（Dockerfile 增加 COPY compare-server-conn-linux /compare-server-conn）
# WSL 内运行 A/B 与四路重复测试：
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_worker_compare.sh       # 延迟/吞吐/慢 handler/突发
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_worker_ab_repeat.sh     # 256/1024 交替重复 4 轮
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_fourway_repeat.sh       # 四路交替重复 3 轮
bash /mnt/d/LYHarry/wskitnew/tests/compare/run_worker_extra_ab.sh      # 延迟/突发重复 3 轮
STAGES='10000 50000 100000 200000' FRAMEWORKS='wskit wskit-conn' \
  bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase2.sh            # 20 万连接内存对比
```

## 15. 最新三方复测：wskit vs melody vs centrifuge（2026-12-24，HEAD `0dc8205`）

> 被测代码：wskit 当前 HEAD `0dc8205`（**jobs 队列重构为按需增长**，`HandlerQueueSize` 默认 64→256）；melody `D:\SourceCode\melody`（f26c4a5）；centrifuge `D:\SourceCode\centrifuge`（c455926）。
> 口径与 §13 完全一致：真实 TCP + 真实 WebSocket 握手 + 真实跨容器网络；**每个框架只启动 1 个服务端容器**，客户端按规模启动 1~12 个容器（每容器独立源 IP，突破单机临时端口上限）。本轮为单机模式，未接 Redis broker/registry（环境中 Redis 可用，密码实际为 `reids123.`，注意与口述 `redis123.` 字符顺序不同，本次对比未使用）。
> 吞吐/CPU 采用 **3 轮交替顺序取中位数** 降噪；其余为同阶段独立测得，全部 `missing=0 / writeErrs=0 / readErrs=0`（突发场景除外，单独标注）。

### 15.1 单连接一问一答延迟（3000 次，预热 100 次，35B JSON）

| 实现 | mean | p50 | p90 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|---:|
| wskit | 65.0 µs | 59 | 81 | 150 | 256 | 443 |
| melody | **62.7 µs** | **60** | **75** | **115** | **191** | **288** |
| centrifuge | 66.9 µs | 62 | 82 | 126 | 244 | 773 |

单位 µs，含客户端写帧 + 网络往返 + 服务端回显 + 客户端读帧。本轮 melody 单连接延迟略低（VM 噪声级别，与 §13 互有胜负），三者同档；centrifuge 偶发 max 偏高（773µs，JSON 协议首包解析）。

### 15.2 持续回显吞吐（8s，pipeline=8，0 错误 0 丢包）

| 连接数 | wskit msg/s | melody msg/s | centrifuge msg/s |
|---:|---:|---:|---:|
| 16 | 287,205 | 333,622 | 324,629 |
| 64 | 387,505 | 460,152 | 395,578 |
| 256（单轮） | 446,712 | 559,608 | 514,310 |
| 1024 | 444,103 | 591,686 | 480,407 |
| 4096（单独轮次） | 360,506 | 425,020 | 404,026 |
| **256（3 轮交替中位数）** | **453,243**（444,624~487,509） | **558,715**（547,288~574,948） | **538,242**（530,517~544,285） |

- 排名稳定：**melody > centrifuge > wskit**。wskit 约为 melody 的 81%、centrifuge 的 84%（@256 中位数）。
- 4096 连接高并发持续回显三者均 0 错误 0 丢失，说明数万级连接下均可稳定承载常规流量。
- 与 §13/§14 趋势一致：wskit 稳态吞吐未超过 melody/centrifuge，差距约 16%~19%。

### 15.3 代码执行效率（256 连接，服务端 CPU 口径，3 轮中位数）

| 实现 | qps（中位） | CPU µs/msg（中位，范围） | allocs/msg | B/msg |
|---|---:|---:|---:|---:|
| wskit | 453,243 | 17.65（16.78~18.35） | **2.01** | **522.0** |
| melody | **558,715** | **12.87**（12.40~13.16） | **2.01** | **522.4** |
| centrifuge | 538,242 | 13.06（12.79~13.16） | 8.42 | 578.0 |

- **单消息 CPU 成本**：melody ≈ centrifuge（~13 µs/msg），wskit ~17.7 µs/msg，高约 **36%~41%**，这是稳态吞吐差距的直接来源（与全局 worker 池/出站队列调度开销相关）。
- **分配次数**：wskit 与 melody 持平（每消息 2 次、~522B），显著优于 centrifuge 的 8.42 次/578B（JSON 协议编解码开销）。
- 慢 handler 并发（64 连接、handler sleep 2ms、pipeline 8、8s）：wskit **50,644 msg/s**，melody 23,208，centrifuge 23,174；wskit 默认 `HandlerConcurrency=2`（每连接 2 路并行消费）约为另外两者（默认每连接串行）的 **2.18 倍**，三者均 0 错误。

### 15.4 每连接内存占用（200,000 连接，GC 后）

| 实现 | 堆/连接 | 栈/连接 | 协程/连接 | 服务端 RSS 总量 | RSS/连接 |
|---|---:|---:|---:|---:|---:|
| wskit | **5.34 KB** | **6.33 KB** | 2.00 | **3.093 GiB** | **16.22 KB** |
| melody | 28.61 KB | 7.92 KB | 2.00 | 5.862 GiB | 30.73 KB |
| centrifuge | 12.58 KB | 12.03 KB | 2.00 | 5.892 GiB | 30.89 KB |

- 线性扩展（10k / 50k / 100k / 200k 服务端 RSS）：wskit 0.17 / 0.80 / 1.54 / **3.09 GiB**，melody 0.30 / 1.47 / 2.93 / 5.86 GiB，centrifuge 0.31 / 1.48 / 2.91 / 5.89 GiB。
- **对比 §13（HEAD 9221631，jobs 为固定 chan）**：wskit 200k RSS **3.56→3.09 GiB（-13.2%）**，堆/连接 **7.67→5.34 KB（-30.4%）**，RSS/连接 **18.66→16.22 KB（-13.1%）**。jobs 队列改为按需增长后，消除了每连接固定 256 槽 chan 的预分配，空载连接内存进一步下降。
- wskit 每连接 RSS 比 melody / centrifuge 低约 **47%**，连接密度最高。

### 15.5 最大连接数与最大并发（15 GiB 宿主，单服务端）

| 规模 | wskit | melody | centrifuge |
|---|---|---|---|
| 200,000 | 稳定（RSS 3.093 GiB） | 稳定（RSS 5.862 GiB） | 稳定（RSS 5.892 GiB） |
| 250,000 | **稳定**（RSS 4.392 GiB，堆 1312 MB / 栈 1911 MB） | **稳定**（RSS 7.316 GiB，堆 6990 MB / 栈 1918 MB） | **稳定**（平缓建连+沉降后，RSS 7.327 GiB，堆 3087 MB / 栈 2936 MB） |
| 300,000 | 进程存活（RSS 5.13 GiB，CPU ~0.87 核），但 `/stats` 运行时采样在 60s 窗口内无响应，本机无法干净确认 | 未测（服务端 7.3 GiB + 客户端 ~5 GiB 已逼近宿主上限） | 未测（同上） |

- 三者均实测通过 **250,000 并发长连接**（10~12 个客户端容器累计，单服务端容器，`ReadDeadline=60s` 心跳存活，GC 后连接数无丢失）。
- wskit 300k：服务端进程未崩溃、连接已建立（客户端 hold 模式报告就绪），但 `runtime.ReadMemStats` 扫描 ~60 万 goroutine + ~1.5 GiB 堆 + 同步 GC 在测试窗口内无响应，无法采集到有效 stats；这是**采样/运行时开销在极端规模下的表现**，不代表连接不可用，但在 15 GiB 本机上无法给出干净的 300k 确认数据。
- 受宿主机 15 GiB 内存限制（服务端 + 客户端容器同机），**无法实测 100 万**：仅服务端按 16~31 KB/连接计算即需 16~31 GB，另需客户端容器内存。按单服务端 15 GiB 外推理论上限：wskit **~95 万**，melody / centrifuge 约 **50 万**，wskit 同等内存可承载连接数最高。
- 最大并发处理：各连接数并发回显均 0 错误；慢 handler 场景 wskit 每连接默认 2 路并发（可配至 64），实测吞吐约为 melody/centrifuge 的 2.18 倍。

### 15.6 高并发与突发峰值容灾

**默认配置**（wskit `HandlerQueueSize=256` / `SendQueueSize=256`；melody `MessageBufferSize=256`；centrifuge 默认）：

| 场景（连接数×每连接突发） | 目标消息 | wskit | melody | centrifuge |
|---|---:|---|---|---|
| 500 × 32 | 16,000 | 0 丢失 | 0 丢失 | 0 丢失 |
| 500 × 200 | 100,000 | **0 丢失**（§13 同配置为丢失 63.2%） | 0 丢失 | 0 丢失 |
| 500 × 500 | 250,000 | 丢失 46.2%，4003×195，readErrs 215 | 丢失 34.8%（静默丢弃，0 断连） | 0 丢失 |
| 500 × 1000 | 500,000 | 丢失 73.3%，4003×342 | 丢失 49.2%（静默丢弃，0 断连） | 0 丢失 |
| 10,000 × 50 | 500,000 | 0 丢失 | 0 丢失 | 0 丢失 |

- `HandlerQueueSize` 默认 64→256 后，**500×200 从丢失 63.2% 降为 0 丢失**，默认突发容灾明显改善。
- wskit 超队列阈值按慢消费者主动断开（4003），不静默丢消息但牺牲连接；melody 缓冲满时静默丢弃（客户端无断连、无错误回包）；centrifuge 默认缓冲激进，50 万瞬时消息全部回包。
- 高并发 + 中等峰值（10000 连接 × 50）三者均 0 丢失，问题集中于**单连接瞬时突发超过队列深度**。

**调大队列后**（500×1000，50 万瞬时；wskit `SendQueueSize=4096 / HandlerQueueSize=1024`，melody 缓冲 4096，centrifuge 默认）：三者均 **0 丢失、0 断连**，wskit 可调平 centrifuge。

### 15.7 结论：能否超过 melody / centrifuge

| 指标 | 结论 |
|---|---|
| 支持的最大连接数 | 三者均实测 25 万；wskit 内存最低，同等内存理论上限最高（~95 万 vs ~50 万，**可超过**） |
| 支持的最大并发处理 | wskit 默认每连接 2 worker，慢 handler 吞吐 2.18× melody/centrifuge（**可超过**）；纯连接并发三者同档 |
| 单连接执行延迟 | 三者同档，本轮 melody 略低（噪声级互有胜负，wskit **未稳定超过**） |
| 单消息 CPU 效率 | melody ≈ centrifuge 优于 wskit（17.7 µs vs ~13 µs，wskit **未超过**） |
| 内存占用 | wskit 显著最优：16.22 KB/连接，200k 总 RSS 3.09 GiB vs 5.86 / 5.89 GiB，低约 **47%**（**超过**，且较 §13 再降 13%） |
| 内存分配 | wskit 2.01 allocs / 522B 与 melody 持平，优于 centrifuge 的 8.42 allocs / 578B（**超过 centrifuge**） |
| 吞吐量 | melody 最高，centrifuge 次之，wskit 低约 16%~19%（**未超过**） |
| 突发峰值容灾 | 默认 centrifuge 最优（50 万瞬时 0 丢失）；wskit 默认 500×200 已 0 丢失，但 500×500/1000 仍触发 4003；调大 `HandlerQueueSize`/`SendQueueSize` 后 0 丢失，可追平 centrifuge；中等峰值 10k×50 三者均 0 丢失 |

**总体**：wskit 在 **内存占用 / 连接密度、慢 handler 并发度、内存分配（相对 centrifuge）** 上超过 melody/centrifuge；在 **稳态吞吐、单消息 CPU 效率、默认极端突发容灾** 上未超过。本轮 `jobs` 队列按需增长 + `HandlerQueueSize` 默认提到 256 后，大连接内存（200k RSS -13%、堆/连接 -30%）与默认突发容灾（500×200 63.2%→0 丢失）较 §13 进一步改善。若业务以单连接极端突发为主，建议按突发规模显式调大 `HandlerQueueSize`/`SendQueueSize`。

### 15.8 复现方式

```powershell
# 1) 交叉编译 Linux 静态二进制（HEAD 已无 WriteBatchSize，compare/server 已同步移除该字段）
cd tests/compare
$env:CGO_ENABLED='0'; $env:GOOS='linux'; $env:GOARCH='amd64'
go build -trimpath -ldflags '-s -w' -o bin/compare-server-linux ./server
go build -trimpath -ldflags '-s -w' -o bin/compare-client-linux ./client
Remove-Item Env:CGO_ENABLED,Env:GOOS,Env:GOARCH

# 2) WSL 内构建 scratch 镜像（需同时存在 compare-server-conn-linux / compare-server-batch-linux，镜像才兼容旧脚本）
wsl -u root bash -lc "cp /mnt/d/LYHarry/wskitnew/tests/compare/bin/compare-server-linux /mnt/d/LYHarry/wskitnew/tests/compare/bin/compare-client-linux /root/compare-build/ && docker build -t compare-bench:latest /root/compare-build"

# 3) 依次运行各阶段
wsl -u root bash -lc "OUT=/root/compare-results-latest bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase1.sh"   # 延迟/吞吐/分配/慢 handler/默认突发
wsl -u root bash -lc "OUT=/root/compare-results-latest STAGES='10000 50000 100000 200000' bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase2.sh"  # 20 万连接与内存
wsl -u root bash -lc "OUT=/root/compare-results-latest bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase3.sh"   # 突发峰值与队列调优
wsl -u root bash -lc "OUT=/root/compare-results-latest bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase4.sh"   # 服务端 CPU 效率
wsl -u root bash -lc "OUT=/root/compare-results-latest bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase5.sh"   # 4096 连接高并发
wsl -u root bash -lc "OUT=/root/compare-results-latest ROUNDS=3 CONNS=256 DUR=6s bash /mnt/d/LYHarry/wskitnew/tests/compare/run_repeat.sh"  # 3 轮交替中位数
# 25 万/30 万上限探测（平缓建连 + 沉降采样，避免建连风暴期间 stats 接口过载）
wsl -u root bash -lc "OUT=/root/compare-results-latest FRAMEWORKS='wskit centrifuge' bash /mnt/d/LYHarry/wskitnew/tests/compare/run_scale_retry.sh"
```
## 16. CPU profile 定位与弹性单连接 worker 优化（2026-12-25，HEAD `0dc8205` + 工作区改动）

> 目标：在第 15 节基线上按 CPU profile 定位剩余瓶颈，实现 P0（弹性单连接 worker，去掉全局 worker 池）+ P1（热路径精简 + writePump 批量 drain），并与 melody / centrifuge 做同轮 A/B。
> 约束：保持“handler 必须走 jobs 队列”的框架设计，不做读路径内联 handler。

### 16.1 优化前 CPU profile（256 连接稳态回显，30s 采样）

wskit 506k qps / 234.01s 样本（7.80 核）；melody 525k qps / 208.11s（6.94 核）。

| 项 | wskit | melody | 说明 |
|---|---:|---:|---|
| CPU/消息 | 15.41 µs | 13.21 µs | 差距 +2.20 µs/msg |
| syscall 合计 | 142.37 s（60.8%） | 150.13 s（72.1%） | 写 syscall 112.0 s（47.8%），读 32.8 s（14.0%） |
| 非 syscall 合计 | 91.64 s（6.03 µs/msg） | 57.98 s（3.68 µs/msg） | 差距全部在这里 |

非 syscall 差值（33.6 s）分解：

| 来源 | 耗时 | 占比 | 细节 |
|---|---:|---:|---|
| 全局 worker 池 push/pop | 17.58 s | 52% | `Cond.Signal` 2.94 s + `Cond.Wait` 7.26 s + 全局 mutex lock/unlock 约 6.9 s；`workerPool.run` 17.25 s（7.37%） |
| GC / 栈扫描 | 约 8.7 s | 26% | `scanstack` 7.80 s（melody 1.75 s），其中 `scanframeworker` 4.72 s 为 1024 个常驻 worker 的栈；`gcBgMarkWorker` 7.56 vs 4.15 s |
| 队列/原子 | 约 4.9 s | 15% | `tryPop` 1.70 + `tryPush` 1.03 + `hasItems` 0.39 + `pending`/`queuedBytes` 0.65 |
| writePump/out 队列 | 约 1.3 s | 4% | `Send`→`out.tryPush`→`wakeNotEmpty` 2.22 s（含 chansend 1.60 s） |
| 竞争类 | — | — | `futex` 10.12 vs 7.22 s、`procyieldAsm` 5.50 vs 1.72 s、`lock2` 8.02 vs 4.45 s，主因 1024 worker 争抢同一全局锁 |

其他发现：`decodeEnvelope` 1.45 s（`hasRoute` 1.41 s，约 0.09 µs/msg）；写 syscall 每条消息一次（gorilla `WriteMessage`），占服务端 CPU 约 48%，是双方共同的大头。

### 16.2 本轮代码改动（工作区，未提交）

- `workers.go`：删除全局 `workerPool`，改为**连接内弹性 worker**。`enqueue` 后 `ensureWorker(queued)`：空闲 worker 足够则只投递唤醒令牌；否则在 `HandlerConcurrency` 上限内按需 `go runWorker()`。worker 批量/连续消费 `jobs`，空闲 50ms（`workerIdleTimeout`）自动退出；队列有积压时 worker 通过 `ensureExtraWorker` 补齐并发；退出前在 `workerMu` 内复查 `jobs`，避免与入队竞态丢消息。
- `conn.go`：移除 `active` 槽位 CAS 与 `consumeJobs`；`enqueue` 改用 `tryPushLen` 一次拿队列长度；`writePump` 一次唤醒后循环排空 out 队列（不再每条消息走一轮 `select`）。
- `queue.go`：新增 `tryPushLen`（入队并返回长度）。
- `close.go`：`invokeClose` 在 `pending.Wait()` 后调用 `stopWorkers()`（关闭 `workerStop` 广播、`workerWG.Wait()`）；移除 `h.workers.close()`。
- `hub.go`：移除 `workers` 字段。
- `config.go` / `README.md`：`WorkerCount` 标记为已废弃（保留字段兼容旧配置，不再生效）；`HandlerConcurrency` 文档改为按需拉起、空闲 50ms 退出。
- 注：批量 `tryPopBatch` 初版实现因一次把积压全部弹出、破坏 `HandlerConcurrency` 并发扩容，已回退为逐条 pop + 积压时补 worker。

### 16.3 A/B 结果（同轮 4 路交替 3 轮取中位数）

**吞吐与 CPU 效率**（8s→6s，pipeline=8，0 错误 0 丢失）：

| 连接数 | 实现 | qps 中位数（范围） | CPU µs/msg | allocs/msg | B/msg |
|---:|---|---:|---:|---:|---:|
| 256 | wskit 基线 | 469,780（452,785~480,892） | 17.56 | 2.01 | 522.0 |
| 256 | **wskit-elastic** | **502,099**（496,498~549,583） | **15.19** | 2.01 | 521.9 |
| 256 | melody | 535,488（516,490~582,594） | 13.52 | 2.01 | 522.5 |
| 256 | centrifuge | 530,742（521,476~571,067） | 13.35 | 8.42 | 577.5 |
| 1024 | wskit 基线 | 444,767（417,428~457,578） | 19.56 | 2.04 | 527.4 |
| 1024 | **wskit-elastic** | **525,212**（495,345~538,812） | **16.42** | 2.09 | 530.7 |
| 1024 | melody | 578,716（563,480~581,363） | 13.95 | 2.02 | 529.0 |
| 1024 | centrifuge | 510,358（483,974~542,411） | 15.79 | 8.42 | 574.4 |

- 相对基线：256 连接 **+6.9%**（范围上限 +14.4%）、CPU/msg **-13.5%**；1024 连接 **+18.1%**、CPU/msg **-16.1%**。
- 相对 melody：256 连接 -6.2%、1024 连接 -9.2%（仍落后）；相对 centrifuge：256 连接 -5.4%，1024 连接 **+2.9%**（已反超）。
- 单独 48s profile 运行中 elastic 达 549,990 qps、CPU/msg 13.27 µs（7.30 核），与 melody（13.21）/ centrifuge（13.06）同档。

**慢 handler（64 连接、handler 2ms）**：基线 51,191 / elastic 50,622 msg/s（-1.1%，在噪声内），`HandlerConcurrency=2` 并发能力保持。

**内存（空闲连接，GC 后）**：

| 规模 | wskit 基线 RSS | wskit-elastic RSS | 基线堆 | elastic 堆 |
|---:|---:|---:|---:|---:|
| 10k | 171.6 MiB | 169.3 MiB | 53.6 MB | 53.7 MB |
| 50k | 800.3 MiB | 799.3 MiB | 262.1 MB | 264.7 MB |
| 100k | 1.545 GiB | 1.536 GiB | 522.9 MB | 528.4 MB |
| 200k | 3.105 GiB（16.28 KB/conn） | **3.078 GiB（16.14 KB/conn）** | 1044.2 MB | 1056.0 MB |

- 200k 空闲连接 goroutines：基线 401,029（含 1024 常驻 worker）→ elastic 400,005（恰好 2/conn，空闲连接 0 worker）。
- 200k 建连累计 CPU：93.49 s → 87.36 s（**-6.6%**）。内存中性略优，保持对 melody/centrifuge 约 47% 的优势。

**突发容灾（默认队列 256）**：

| 场景 | wskit 基线 | wskit-elastic | 说明 |
|---|---|---|---|
| 500 × 200 | 0 丢失 | 0 丢失 | 一致 |
| 500 × 500（单次诊断） | 丢失 48.7%，4003 断连 204 | 丢失 78.9%，4003 断连 396 | **elastic 变差** |
| 500 × 1000 | 丢失 72.6~73.4%，4003 298~311 | 丢失 87.6~88.0%，4003 423~432 | **elastic 变差** |
| 500 × 1000（调大队列 `-queue 1024 -sendq 4096`） | 0 丢失 | 0 丢失 | 一致，可调平 |
| 10,000 × 50（诊断） | 0 丢失 | 0 丢失 | 一致 |

原因：elastic 去掉了全局锁后读路径更快（`enqueue` 9.82 s → 3.20 s），500 条连接同时瞬时灌入 1000 条时更快触达 `HandlerQueueSize=256` 上限并触发 4003 慢消费者关闭；基线是全局锁把读路径“限速”了，属于偶然背压，并非更强的容灾。生产若存在单连接千级瞬时突发，应显式调大 `HandlerQueueSize`/`SendQueueSize`（队列按需增长，空闲连接无内存代价）。

### 16.4 优化后 profile（256 连接，48s 运行内 30s 采样）

elastic：218.91 s 样本（7.30 核），qps 549,990，**13.27 µs/msg**。

| 项 | 基线 | elastic | 变化 |
|---|---:|---:|---:|
| 总 CPU/msg | 15.41 µs | **13.27 µs** | -13.9% |
| `enqueue` | 9.82 s | 3.20 s | -67% |
| worker 侧（`workerPool.run`+`consumeJobs`） | 24.54 s | `runWorker` 10.43 s（`drainJobs` 4.39 + `dispatch` 3.32） | 全局池开销消失 |
| `scanstack` | 7.80 s | 4.59 s | -41%（协程 1536→约 768） |
| `gcBgMarkWorker` | 7.56 s | 6.33 s | -16% |
| `futex` / `procyieldAsm` / `lock2` | 10.12 / 5.50 / 8.02 s | 7.76 / 2.05 / 5.00 s | 竞争明显下降 |
| syscall 占比 | 60.8% | 66.8% | 写 syscall（`writePump` 129.66 s，59.2%）成为绝对大头 |

剩余可优化项（按 profile）：① 写 syscall 每消息 1 次（约 7.4 µs/条），需要帧合并/writev 才能摊薄，是下一步最大杠杆；② `decodeEnvelope` 1.11 s（0.5%）；③ `selectgo` 8.13 s（worker 唤醒 + writePump），可继续减少令牌唤醒次数。

### 16.5 复现

```powershell
# 构建弹性变体二进制（tests/compare 为独立 module，replace 指向工作区 wskit）
cd tests/compare
$env:CGO_ENABLED='0'; $env:GOOS='linux'; $env:GOARCH='amd64'
go build -trimpath -ldflags '-s -w' -o bin/compare-server-elastic-linux ./server
Remove-Item Env:CGO_ENABLED,Env:GOOS,Env:GOARCH
# WSL：复制到 /root/compare-build 并重建 compare-bench:latest（Dockerfile 含 compare-server-elastic）
wsl -u root bash -lc "bash /mnt/d/LYHarry/wskitnew/tests/compare/run_ab_elastic.sh"          # 4 路交替吞吐 / 慢 handler / 突发
wsl -u root bash -lc "OUT=/root/compare-results-elastic FRAMEWORKS='wskit wskit-elastic' STAGES='10000 50000 100000 200000' bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase2.sh"
wsl -u root bash -lc "OUT=/root/compare-results-elastic/pprof FRAMEWORKS='wskit-elastic' bash /mnt/d/LYHarry/wskitnew/tests/compare/run_pprof.sh"
```
### 16.6 热路径微优化收尾（2026-12-25 追加，②⑤ 处理结果）

对照第 15 节后讨论的 5 项微优化逐条落地情况：

| 项 | 状态 | 说明 |
|---|---|---|
| ① 去掉 `enqueue` 里 `tryAcquireSlot` 后的 `hasItems()` 二次加锁 | ✅ 已随 P0 完成 | 全局池与槽位 CAS 一并移除，`enqueue` 不再有二次加锁 |
| ② `queuedBytes` + `pending` 的 4 次原子操作合并进 jobs 队列锁 | ✅ 本轮完成 | 新增 `jobQueue`（`workers.go`）：同一把锁内维护 `buf/head/limit/maxBytes/bytes/pending`；入队一次锁完成字节上限 + 长度上限检查与入队；出队释放字节额度；`done()` 递减待处理计数，归零时关闭 `waitCh` 唤醒排空等待方（替代 `sync.WaitGroup`）；`close.go` 改用 `jobs.waitDrained()`；移除 `queue.tryPushLen`/`queue.hasItems` |
| ③ 唤醒仅在必要时发送，减少空唤醒 | ✅ 本轮完成 | 拉起新 worker 后仅当存在等待中的 worker（`workerIdle > 0`）才投递唤醒令牌；已达 `HandlerConcurrency` 上限时不再唤醒 |
| ④ `writePump` 一次唤醒后批量排空 out 队列 | ✅ 已随 P1 完成 | 一次唤醒循环 `tryPop` 排空，不再每条消息走一轮 `select` |
| ⑤ `dispatch` 的 `defer recoverHook` 移到消费循环外 | ❌ 不做 | profile 显示 `recoverHook` 仅 0.08 s（0.04%），open-coded defer 开销纳秒级；移到循环外会让单条消息 panic 跳过同批剩余消息、`pending` 不归零导致关闭排空挂起，收益远小于风险，保持逐消息 recover |

**A/B 复测（`/root/compare-results-elastic2`，256 连接 4 路交替 3 轮中位数）**：

| 实现 | qps 中位数（范围） | CPU µs/msg | allocs/msg |
|---|---:|---:|---:|
| wskit 基线（全局池） | 501,131（461,764~506,983） | 16.54 | 2.01 |
| **wskit-elastic（P0+P1+②③）** | **564,480**（462,058~571,488） | **13.64** | 2.01 |
| melody | 554,133（534,027~602,854） | 13.12 | 2.01 |
| centrifuge | 547,563（523,759~590,261） | 12.98 | 8.42 |

- 同轮对比：elastic 中位数首次略高于 melody（+1.9%）与 centrifuge（+3.1%）；CPU/msg 13.64 vs 13.12 / 12.98（仍高 4%~5%）。注意本轮宿主机整体比 16.3 轮快约 3%~7%（基线 469,780→501,131），而 elastic 提升 12.4%，其中 ②③ 的预期收益约 0.3%~0.5%，其余主要来自宿主机噪声，**elastic 与 melody/centrifuge 已处于同一档（±5% 噪声内）**。
- 突发回归不变：默认队列 500×1000 仍为 86.0%~88.1% 丢失（4003 429~437），基线 70.0%~72.7%（4003 289~314）；调大队列仍 0 丢失。该差异源自 elastic 读路径更快触达队列上限，非 ②③ 引入。
- 全部测试通过（`go test ./tests` 15.2s）。

## 17. 最新代码三方复测：wskit vs melody vs centrifuge（2026-12-25，HEAD `9bc8fff`）

> 被测代码：wskit 当前最新 HEAD `9bc8fff`（删除全局 worker 池、还原每连接 2 个固定 worker）；melody `D:\SourceCode\melody`（f26c4a5）；centrifuge `D:\SourceCode\centrifuge`（c455926）。
> 环境与方法：WSL2 Ubuntu，20 vCPU / 15.45 GiB；Docker 真实 TCP + WebSocket，每个框架只启动 **1 个服务端容器**，客户端按规模使用 1~12 个容器（每容器独立源 IP，单个客户端容器最多 25,000 连接）；统一走 `tests/compare` 的回显服务端与压测客户端。宿主机 `nf_conntrack_max` 由默认 `262144` 调整为 `1048576`（默认值会在大约 25~26 万连接处触发新连接超时，导致 30 万实测失败）；`/stats?light=1` 仅用于大连接规模下跳过 `runtime.ReadMemStats` 的 STW 栈扫描。
> 本轮为单机模式对比，不使用 Redis（melody 无集群能力，且要求每个框架仅 1 个服务端）。除特别说明外均为默认配置：wskit `HandlerConcurrency=2 / HandlerQueueSize=256 / SendQueueSize=256 / HandlerQueueBytes=4MiB`，melody `MessageBufferSize=256`，centrifuge 默认。吞吐/CPU 为 3 轮交替中位数（6s/轮），其余为独立测得；常规负载全部 `missing=0 / writeErrs=0 / readErrs=0`。

### 17.1 单连接一问一答延迟（3000 次，预热 100 次，35B JSON）

| 实现 | mean | p50 | p90 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|---:|
| wskit | 78.5 µs | 70 | 103 | 222 | 331 | 373 |
| melody | **72.0 µs** | **66** | **88** | **160** | 313 | 874 |
| centrifuge | 74.7 µs | 68 | 94 | 186 | **287** | **344** |

单位 µs，含客户端写帧 + 网络往返 + 服务端回显 + 客户端读帧。三者同一量级（µs 级），本轮 melody 平均值略低，wskit p99 略高（222 vs 160/186 µs）。

### 17.2 持续回显吞吐（pipeline=8，0 错误 0 丢失）

| 连接数 / 方式 | wskit msg/s | melody msg/s | centrifuge msg/s |
|---|---:|---:|---:|
| 16（单轮 8s） | 290,679 | 311,463 | 321,036 |
| 64（单轮 8s） | 359,152 | 442,693 | 403,999 |
| 256（3 轮中位，6s） | **481,826**（472,506~493,034） | **519,859**（512,799~521,488） | **511,692**（492,687~512,954） |
| 1024（3 轮中位，6s） | **521,693**（520,944~571,192） | **578,730**（571,033~598,979） | **503,537**（485,103~530,570） |
| 4096（单轮 8s） | 502,820 | 524,697 | 494,289 |
| 10,000（单轮 8s） | 487,574 | 520,849 | 517,773 |

- 总体排名仍是 **melody > wskit ≈ centrifuge**：256 连接 wskit 比 melody 低 7.3%、比 centrifuge 低 5.8%；1024 连接 wskit 反超 centrifuge 3.6%、比 melody 低 9.9%；4096/10000 高并发下与 melody 差 4.2%/6.4%，与 centrifuge 基本持平（+1.7% / -5.8%）。
- 相对 §15（全局 worker 池，256 中位 453,243、1024 单轮 444,103）：当前单连接 worker 版吞吐提升约 **+6.3%（256）/ +17%（1024）**，与 melody/centrifuge 的差距由 §15 的 16%~19% 收窄到 **4%~10%**；但仍未稳定超过 melody。
- 10,000 连接持续回显与 4,096/1,024 连接一样均 0 错误、0 丢包，说明数万级长连接常规流量稳定。

### 17.3 代码执行效率与内存分配（256 / 1024 为 3 轮中位，4096 / 10000 为单轮）

| 连接数 | 实现 | CPU µs/msg | allocs/msg | B/msg |
|---:|---|---:|---:|---:|
| 256 | wskit | 15.63 | **2.01** | **521.9** |
| 256 | melody | **13.98** | **2.01** | 522.6 |
| 256 | centrifuge | 13.95 | 8.42 | 577.5 |
| 1024 | wskit | 16.26 | 2.03 | 526.6 |
| 1024 | melody | **14.03** | 2.02 | 529.0 |
| 1024 | centrifuge | 16.08 | 8.42 | 574.5 |
| 4096 | wskit | 18.20 | 2.09 | 539.6 |
| 4096 | melody | 16.51 | 2.07 | 549.2 |
| 4096 | centrifuge | **16.13** | 8.47 | 587.2 |
| 10000 | wskit | 19.05 | 2.23 | 569.2 |
| 10000 | melody | 17.88 | 2.17 | 591.8 |
| 10000 | centrifuge | **15.61** | 8.60 | 615.3 |

- **CPU/msg**：256/1024 连接下 wskit 比 melody 高 11.8%/15.9%，比 centrifuge 高 12.0%/1.1%；高并发 4096/10000 下与 melody 差 10.2%/6.5%。执行效率 melody 仍最优，wskit 在 1024 连接已与 centrifuge 同档，但仍未超过 melody。
- **分配**：wskit 每消息 2.01~2.23 次分配、522~569B，与 melody 持平，显著优于 centrifuge 的 8.42~8.60 次/575~615B（JSON 协议编解码开销）。
- **慢 handler 并发**（64 连接、handler sleep 2ms、pipeline 8、8s）：wskit **50,002 msg/s**，melody 23,302，centrifuge 23,390；wskit 默认每连接 2 worker，为另外两者默认串行消费的 **2.14~2.15 倍**，三者均 0 错误。

### 17.4 内存占用、最大连接数（GC 后）

| 规模 / 指标 | wskit | melody | centrifuge |
|---|---:|---:|---:|
| 200k 堆/连接 | **6.99 KB** | 28.62 KB | 12.61 KB |
| 200k 栈/连接 | 10.52 KB | **7.91 KB** | 12.03 KB |
| 200k 协程/连接 | 4.00 | **2.00** | **2.00** |
| 200k RSS 总量 | **4.240 GiB** | 5.857 GiB | 5.922 GiB |
| 200k RSS/连接 | **22.23 KB** | 30.71 KB | 31.05 KB |
| 300k 堆/连接 | **7.02 KB** | 28.63 KB | 12.68 KB |
| 300k 栈/连接 | 13.28 KB | **8.01 KB** | 12.07 KB |
| 300k 协程/连接 | 4.00 | **2.00** | **2.00** |
| 300k 实测连接数 | **300,000** | **300,000** | 299,969 |
| 300k RSS 总量 | **7.391 GiB** | 8.850 GiB | 8.110 GiB |
| 300k RSS/连接 | **25.83 KB** | 30.93 KB | 28.35 KB |

- **最大连接数**：三种框架在平缓建连（每容器间隔 3s、`dialconc=256`、沉降 45~60s）下均实测稳定承载 **30 万长连接**（centrifuge 为 299,969，31 个拨号未成）；250k 规模三者亦均 250,000 稳定通过。本机 15.45 GiB 下无法实测 100 万连接：按 300k 实测 RSS 线性外推，仅服务端独占 15.45 GiB 时理论约 wskit **62 万**、centrifuge **57 万**、melody **52 万**；100 万连接仅 wskit 服务端即需约 25.8 GB，另需客户端内存。
- **内存对比**：wskit 300k RSS 比 centrifuge 低 **8.9%**、比 melody 低 **16.5%**，堆/连接最低（7.02 KB）；但相对 §15（全局池：200k RSS 3.093 GiB、堆 5.34 KB/连接、2 协程/连接），当前还原每连接 2 个固定 worker 后协程由 2→4 个/连接，**200k RSS 升至 4.240 GiB（+37%）**，对 melody/centrifuge 的 RSS 优势由 §15 的约 47% 收窄至 200k 约 28%、300k 约 9%~17%。若后续重新采用按需拉起/空闲退出的弹性单连接 worker，可在保留当前吞吐的同时把空闲连接的协程数降回 2 个/连接。
- `nf_conntrack_max` 影响：默认 262,144 时，300k 建连约在 25.3 万处失败；调高到 1,048,576 后 300k 全部建立成功，做 30 万以上容量验证需先调整该项。

### 17.5 高并发与突发峰值容灾（默认配置，500 连接场景）

| 场景 | 目标消息 | wskit | melody | centrifuge |
|---|---:|---|---|---|
| 500 × 32 | 16,000 | 0 丢失 | 0 丢失 | 0 丢失 |
| 500 × 200 | 100,000 | **0 丢失** | 0 丢失 | 0 丢失 |
| 500 × 500 | 250,000 | 丢失 **87.1%**（完成 3.17 万，4003×440，readErrs 443） | 丢失 **31.1%**（静默丢弃，0 断连） | **0 丢失** |
| 500 × 1000 | 500,000 | 丢失 **92.1%**（实际回包 3.74 万，4003×469、1006×3，readErrs 485、writeErrs 76） | 丢失 **55.6%**（回包 22.21 万，静默丢弃，0 断连） | **0 丢失** |
| 10,000 × 50 | 500,000 | **0 丢失** | **0 丢失** | **0 丢失** |
| 500 × 1000（调大队列 `-queue 1024 -sendq 1024`） | 500,000 | **0 丢失** | **0 丢失** | **0 丢失** |

- 默认配置下：中等峰值 500×200 与高并发峰值 10,000×50 三者均 0 丢失；单连接千级瞬时突发时 **centrifuge 默认容灾最好（0 丢失）**，melody 静默丢弃约 31%~56%，wskit 对慢消费者主动 4003 断开（500 连接中 440~469 条被关闭），虽不静默丢数据但牺牲连接。调大 `HandlerQueueSize/SendQueueSize` 到 1024 后三者均 0 丢失。
- 与 §15（全局 worker 池）相比，wskit 默认极端突发丢失率由 46.2%~73.3% 上升至 87.1%~92.1%：单连接 worker 读路径不再受全局锁限速，更快触达 256 队列上限；这不是容量下降，业务若存在单连接千级突发应按峰值调大 `HandlerQueueSize/SendQueueSize`。
- **同时建连风暴观察**：10 个客户端容器各自 25k 连接、每容器 512 并发拨号同时启动（共 25 万目标）时，wskit 保持 249,930、melody 249,993，而 centrifuge 在 180s 后服务端仅余 140,897（客户端容器均自报 25,000 连接就绪），改为平缓建连后才稳定 25 万/30 万；推测与 centrifuge 默认 25s Ping / 10s Pong 超时在 CPU 饱和阶段误判有关。若业务存在建连风暴，wskit/melody 的心跳容忍度更宽。

### 17.6 结论：最新代码能否超过 melody / centrifuge

| 指标 | 结论 |
|---|---|
| 支持的最大连接数 | 三者均实测 30 万；wskit 单连接 RSS 最低（25.83 KB vs 28.35/30.93 KB），同等内存理论连接上限最高（**可超过**，但 15 GiB 本机无法验证 100 万） |
| 支持的最大并发处理 | 默认每连接 2 worker，慢 handler 吞吐 2.14~2.15× melody/centrifuge（**可超过**）；10,000 连接持续回显 0 错误，常规并发三家同档 |
| 单连接执行延迟 | melody 72.0 < centrifuge 74.7 < wskit 78.5 µs，同一量级；wskit p99 略高（**未稳定超过**） |
| 单消息 CPU 效率 | 256/1024 连接 wskit 15.63/16.26 µs，高于 melody 13.98/14.03 与 centrifuge 13.95/16.08；1024 与 centrifuge 持平，仍低于 melody（**未超过**） |
| 内存占用 | 200k/300k RSS 均为最低（300k 7.391 GiB vs 8.11/8.85 GiB，低 8.9%/16.5%）；但较 §15 优势因 4 协程/连接从 47% 收窄（**超过，优势变小**） |
| 内存分配 | 2.01~2.23 allocs / 522~569B，与 melody 持平，明显优于 centrifuge 8.42~8.60 allocs / 575~615B（**超过 centrifuge**） |
| 吞吐量 | 256/1024 中位 481,826 / 521,693 msg/s：1024、4096 上超过/持平 centrifuge，但 256 与 10000 连接仍落后 centrifuge 约 5.8%，三者总体仍为 melody > wskit ≈ centrifuge（**未超过 melody**，较 §15 差距减半） |
| 高并发/突发峰值容灾 | 500×200 与 10000×50 三者 0 丢失；500×500/1000 默认 wskit 丢失 87.1%/92.1%（4003 断连），弱于 melody（静默丢 31.1%/55.6%）与 centrifuge（0 丢失）；调大队列 1024 后三者均 0 丢失；建连风暴下 wskit/melody 比 centrifuge 更稳（**默认极端突发未超过，可调优追平**） |

**总体判断**：最新 HEAD（每连接 worker 版）相对 §15 的全局 worker 池**吞吐与 CPU 效率明显改善、内存占用上升**。在当前代码下，wskit 在 **最大连接密度/内存占用、单连接并发处理、内存分配（相对 centrifuge）、建连风暴稳定性** 上占优；在 **稳态峰值吞吐、单消息 CPU 效率、极端单连接突发默认容灾与 p99 延迟** 上仍未全面超过 melody/centrifuge，整体定位为 **melody 吞吐最高、wskit 内存与并发能力最强、centrifuge 综合居中且默认突发缓冲最宽松**。若要进一步同时超过两者，优先方向是恢复「每连接按需弹性 worker」（空闲回到 2 协程/连接以夺回内存优势）并继续优化出站写路径/批合并（当前写 syscall 为最大 CPU 开销）。

### 17.7 复现方式

```powershell
# 1) 交叉编译最新代码服务端/客户端（tests/compare 为独立 module，replace 指向 ../../ 与本地 melody/centrifuge）
cd tests/compare
$env:CGO_ENABLED='0'; $env:GOOS='linux'; $env:GOARCH='amd64'
go build -trimpath -ldflags '-s -w' -o bin/compare-server-linux ./server
go build -trimpath -ldflags '-s -w' -o bin/compare-client-linux ./client
Remove-Item Env:CGO_ENABLED,Env:GOOS,Env:GOARCH

# 2) WSL 以 root 重建 scratch 镜像（/root/compare-build/Dockerfile 复制 compare-* 二进制）
wsl -u root bash -lc "cp /mnt/d/LYHarry/wskitnew/tests/compare/bin/compare-server-linux /mnt/d/LYHarry/wskitnew/tests/compare/bin/compare-client-linux /root/compare-build/ && cd /root/compare-build && docker build -q -t compare-bench:latest ."

# 3) 关键 sysctl（nf_conntrack 默认 262144 会在 ~25 万连接处限制新连接）
wsl -u root bash -lc "sysctl -w net.netfilter.nf_conntrack_max=1048576 net.core.somaxconn=65535 net.ipv4.tcp_max_syn_backlog=65535 net.ipv4.ip_local_port_range='1024 65535' net.ipv4.tcp_tw_reuse=1"

# 4) 各阶段（OUT 为结果目录）
wsl -u root bash -lc "OUT=/root/compare-results-head1225 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase1.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase4.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225 ROUNDS=3 CONNS=256 DUR=6s bash /mnt/d/LYHarry/wskitnew/tests/compare/run_repeat.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225/r1024 ROUNDS=3 CONNS=1024 DUR=6s bash /mnt/d/LYHarry/wskitnew/tests/compare/run_repeat.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225 CONNS=4096 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase5.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225 CONNS=10000 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase5.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225 STAGES='10000 50000 100000 200000' bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase2.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase3.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1225 SCALE_SPECS='wskit:300000 melody:300000 centrifuge:300000' SETTLE=45 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_scale_light.sh"
```

## 18. 最新代码三方复测：wskit vs melody vs centrifuge（2026-12-28，HEAD `11b68d3`）

> 被测代码：wskit 当前最新 HEAD `11b68d3`（弹性单连接 worker + out/jobs 队列空闲收缩）；melody `D:\SourceCode\melody`（f26c4a5）；centrifuge `D:\SourceCode\centrifuge`（c455926）。
> 环境与方法：WSL2 Ubuntu，20 vCPU / 15.45 GiB；Docker 真实 TCP + WebSocket，每个框架只启动 **1 个服务端容器**，客户端按规模使用 1~12 个容器（每容器独立源 IP，单容器最多 25,000 连接），统一走 `tests/compare` 回显服务端与压测客户端。`nf_conntrack_max=1048576`，常规负载全部 `missing=0 / writeErrs=0 / readErrs=0`。
> 本轮为单机模式对比，不使用 Redis。除特别说明外均为默认配置：wskit `HandlerConcurrency=2 / HandlerQueueSize=256 / SendQueueSize=256 / HandlerQueueBytes=4MiB`，melody `MessageBufferSize=256`，centrifuge 默认。256 连接吞吐/CPU/分配为 5 轮交替中位数，1024 连接为 3 轮交替中位数，其余为独立测得。

### 18.1 单连接一问一答延迟（3000 次，预热 100 次，35B JSON）

| 实现 | mean | p50 | p90 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|---:|
| wskit | **66.3 µs** | **61** | **82** | **135** | **265** | 416 |
| melody | 68.3 µs | 63 | 83 | 154 | 319 | **384** |
| centrifuge | 77.2 µs | 69 | 108 | 177 | 277 | 604 |

单位 µs，含客户端写帧 + 网络往返 + 服务端回显 + 客户端读帧。wskit 的 mean/p50/p90/p99/p99.9 均为最低，仅 max 略高于 melody。

### 18.2 持续回显吞吐（pipeline=8，0 错误 0 丢失）

| 连接数 / 方式 | wskit msg/s | melody msg/s | centrifuge msg/s |
|---|---:|---:|---:|
| 16（单轮 8s） | 312,649 | **330,659** | 305,551 |
| 64（单轮 8s） | 405,960 | **429,516** | 403,143 |
| 256（5 轮中位，6s） | 492,491（480,617~499,654） | **522,943**（512,775~538,852） | 514,531（501,644~537,804） |
| 1024（3 轮中位，6s） | 567,970（553,961~568,792） | **580,584**（565,672~600,587） | 534,550（533,556~551,877） |
| 4096（单轮 8s） | 530,363 | **549,806** | 514,486 |
| 10,000（单轮 8s） | **492,464** | 475,285 | 480,855 |

- 总体仍是 **melody 略高、wskit 与 centrifuge 同档**：256 连接 wskit 比 melody 低 5.8%、比 centrifuge 低 4.3%；1024 连接 wskit 反超 centrifuge 6.3%、比 melody 低 2.2%；4096 连接比 melody 低 3.5%、反超 centrifuge 3.1%；10,000 连接单轮略高于两者（差距在噪声区间内，三家均 0 错误）。
- 相对 §17（固定每连接 2 worker，HEAD `9bc8fff`）：256 中位 481,826 → 492,491（+2.2%），1024 中位 521,693 → 567,970（+8.9%），吞吐不降反升。

### 18.3 代码执行效率与内存分配

| 连接数 | 实现 | CPU µs/msg | allocs/msg | B/msg |
|---:|---|---:|---:|---:|
| 256（5 轮中位） | wskit | 15.37 | 2.30 | 526.6 |
| 256（5 轮中位） | melody | 13.80 | **2.01** | **522.6** |
| 256（5 轮中位） | centrifuge | **13.55** | 8.42 | 577.9 |
| 1024（3 轮中位） | wskit | 14.66 | 2.30 | 530.2 |
| 1024（3 轮中位） | melody | **13.87** | **2.02** | **528.9** |
| 1024（3 轮中位） | centrifuge | 15.03 | 8.42 | 573.9 |
| 4096（单轮） | wskit | 16.58 | 2.35 | **541.6** |
| 4096（单轮） | melody | 15.50 | **2.07** | 547.9 |
| 4096（单轮） | centrifuge | **15.35** | 8.47 | 586.4 |
| 10,000（单轮） | wskit | 18.57 | 2.46 | **568.7** |
| 10,000（单轮） | melody | 19.47 | **2.18** | 597.9 |
| 10,000（单轮） | centrifuge | **16.66** | 8.61 | 619.1 |

- **CPU/msg**：1024 连接下 wskit 优于 centrifuge（14.66 vs 15.03），仍略逊于 melody；256 与 4096 连接下略高于两者约 1~2 µs；10,000 连接单轮优于 melody（18.57 vs 19.47）但高于 centrifuge。整体与 melody/centrifuge 处于同一量级，未全面超过 melody。
- **分配**：wskit 每消息 2.30~2.46 次分配、527~569B，显著优于 centrifuge（8.42~8.61 次/574~619B）；相对 melody（2.01~2.18 次）多约 0.3 次/消息、约 4B/消息，原因是弹性 worker 在批次间隙退出后重新拉起 goroutine，这是换取空闲连接内存大幅下降的代价。
- **慢 handler 并发**（64 连接、handler sleep 2ms、pipeline 8、8s）：wskit **50,951 msg/s**，melody 24,326，centrifuge 23,882；wskit 默认每连接最多 2 个消费槽位，为另外两者默认串行消费的 **2.09~2.13 倍**，三者均 0 错误。

### 18.4 内存占用、最大连接数（GC 后）

| 规模 / 指标 | wskit | melody | centrifuge |
|---|---:|---:|---:|
| 200k 堆/连接 | **5.35 KB** | 28.62 KB | 12.61 KB |
| 200k 栈/连接 | **6.69 KB** | 7.95 KB | 12.03 KB |
| 200k 协程/连接 | **2.00** | **2.00** | **2.00** |
| 200k RSS 总量 | **3.173 GiB** | 5.775 GiB | 5.369 GiB |
| 200k RSS/连接 | **16.64 KB** | 30.29 KB | 28.15 KB |
| 300k 堆/连接 | **5.38 KB** | 28.63 KB | 12.63 KB |
| 300k 栈/连接 | **8.01 KB** | **8.01 KB** | 12.04 KB |
| 300k 协程/连接 | **2.00** | **2.00** | **2.00** |
| 300k 实测连接数 | **300,000** | **300,000** | **300,000** |
| 300k RSS 总量 | **5.362 GiB** | 8.902 GiB | 7.984 GiB |
| 300k RSS/连接 | **18.74 KB** | 31.11 KB | 27.90 KB |

- **最大连接数**：三种框架在平缓建连（每容器间隔 3s、`dialconc=256`、沉降 45s）下均稳定承载 **30 万长连接**，本轮全部 300,000 建连成功。本机 15.45 GiB 下仍无法实测 100 万连接：按 300k 实测 RSS 线性外推，仅服务端独占 15.45 GiB 时理论约 wskit **约 79 万**（5.362 GiB/30 万 → 100 万约 17.9 GiB）、centrifuge 约 58 万、melody 约 52 万。
- **内存对比**：wskit 300k RSS 比 centrifuge 低 **32.8%**、比 melody 低 **39.8%**，堆/连接与协程数均最低。相对 §17：300k RSS 由 7.391 GiB 降至 5.362 GiB（**-27.5%**），堆/连接由 7.02 KB 降至 5.38 KB，空载协程由 4.00 个/连接降回 2.00 个/连接，重新夺回明显的内存密度优势。

### 18.5 高并发与突发峰值容灾（默认配置，500 连接场景）

| 场景 | 目标消息 | wskit | melody | centrifuge |
|---|---:|---|---|---|
| 500 × 32 | 16,000 | 0 丢失 | 0 丢失 | 0 丢失 |
| 500 × 200 | 100,000 | 0 丢失 | 0 丢失 | 0 丢失 |
| 500 × 500 | 250,000 | 丢失 **77.5%**（完成 5.58 万，4003×370，readErrs 381，writeErrs 24） | 丢失 **32.8%**（静默丢弃，0 断连） | **0 丢失** |
| 500 × 1000 | 500,000 | 丢失 **90.0%**（完成 4.64 万，4003×434、1006×3，readErrs 469，writeErrs 85） | 丢失 **58.9%**（静默丢弃，0 断连） | **0 丢失** |
| 10,000 × 50 | 500,000 | **0 丢失** | **0 丢失** | **0 丢失** |
| 500 × 1000（调大队列 `-queue 1024 -sendq 1024`） | 500,000 | **0 丢失** | **0 丢失** | **0 丢失**（该参数不生效，仍为默认配置） |

- 默认配置下：中等峰值 500×200 与高并发峰值 10,000×50 三者均 0 丢失；单连接千级瞬时突发时 **centrifuge 默认容灾最好（0 丢失）**，melody 静默丢弃约 33%~59%，wskit 对慢消费者主动 4003 断开（500 条连接中 370~434 条被关闭），虽不静默丢数据但牺牲连接。调大 `HandlerQueueSize/SendQueueSize` 到 1024 后三者均 0 丢失。
- 相对 §17：wskit 默认极端突发丢失率由 87.1%/92.1% 略降至 77.5%/90.0%，定性结论不变（单连接 worker 读路径不受全局锁限速，会更快触达队列上限）；业务若存在单连接千级突发应显式调大 `HandlerQueueSize/SendQueueSize`。

### 18.6 结论：最新代码能否超过 melody / centrifuge

| 指标 | 结论 |
|---|---|
| 支持的最大连接数 | 三者均实测 30 万；wskit 单连接 RSS **18.74 KB** 最低（centrifuge 27.90 / melody 31.11 KB），同等内存理论连接上限最高（**可超过**，但 15 GiB 本机无法验证 100 万） |
| 支持的最大并发处理 | 默认每连接 2 个消费槽位，慢 handler 吞吐 **2.09~2.13×** melody/centrifuge（**可超过**）；10,000 连接持续回显 0 错误，常规并发三家同档 |
| 单连接执行延迟 | wskit 66.3 µs < melody 68.3 < centrifuge 77.2，mean/p50/p90/p99/p99.9 均最低（**可超过**），max 略高 |
| 单消息 CPU 效率 | 256 连接 15.37 µs 略高于 melody 13.80 / centrifuge 13.55；1024 连接 14.66 优于 centrifuge 15.03、略逊 melody 13.87；10,000 连接 18.57 优于 melody 19.47 但高于 centrifuge 16.66（**未全面超过**） |
| 内存占用 | 200k/300k RSS 均为最低（300k 5.362 GiB vs 7.984/8.902 GiB，低 **32.8%/39.8%**），堆与协程数最低（**显著超过**，相对 §17 优势重新扩大） |
| 内存分配 | 2.30~2.46 allocs / 527~569B，显著优于 centrifuge（8.42~8.61 allocs / 574~619B）；相对 melody（2.01~2.18 allocs）略高约 0.3 次/消息（**超过 centrifuge，与 melody 基本持平略逊**） |
| 吞吐量 | 256/1024 中位 492,491 / 567,970 msg/s：1024、4096 上超过 centrifuge，256 与 10,000 连接与 centrifuge 同档；相对 melody 256/1024/4096 仍低 2.2%~5.8%，10,000 单轮高 3.6%（**未稳定超过 melody，整体仍为 melody > wskit ≈ centrifuge**） |
| 高并发/突发峰值容灾 | 500×200 与 10,000×50 三者 0 丢失；500×500/1000 默认 wskit 丢失 77.5%/90.0%（4003 断连），弱于 melody（静默丢 32.8%/58.9%）与 centrifuge（0 丢失）；调大队列 1024 后三者均 0 丢失（**默认极端突发未超过，可调优追平**） |

**总体判断**：最新 HEAD（弹性单连接 worker + 队列空闲收缩）相对 §17 的固定 2 worker 版本**内存占用大幅回落、吞吐与 CPU 效率不退化、延迟进一步降低**。在当前代码下，wskit 在 **最大连接密度/内存占用、单连接并发处理、单连接延迟、建连与常规并发稳定性、内存分配（相对 centrifuge）** 上占优；在 **稳态峰值吞吐（相对 melody）、单消息 CPU 效率、极端单连接突发默认容灾** 上仍未全面超过 melody/centrifuge，整体定位仍为 **melody 吞吐略高、wskit 内存与并发能力最强、centrifuge 综合居中且默认突发缓冲最宽松**。

### 18.7 复现方式

```powershell
# 1) 交叉编译最新代码服务端/客户端（tests/compare 为独立 module，replace 指向 ../../ 与本地 melody/centrifuge）
cd tests/compare
$env:CGO_ENABLED='0'; $env:GOOS='linux'; $env:GOARCH='amd64'
go build -trimpath -ldflags '-s -w' -o bin/compare-server-linux ./server
go build -trimpath -ldflags '-s -w' -o bin/compare-client-linux ./client
Remove-Item Env:CGO_ENABLED,Env:GOOS,Env:GOARCH

# 2) WSL 以 root 重建 scratch 镜像（/root/compare-build/Dockerfile 复制 compare-* 二进制）
wsl -u root bash -lc "cp /mnt/d/LYHarry/wskitnew/tests/compare/bin/compare-server-linux /mnt/d/LYHarry/wskitnew/tests/compare/bin/compare-client-linux /root/compare-build/ && cd /root/compare-build && docker build -q -t compare-bench:latest ."

# 3) 关键 sysctl（nf_conntrack 默认 262144 会在 ~25 万连接处限制新连接）
wsl -u root bash -lc "sysctl -w net.netfilter.nf_conntrack_max=1048576 net.core.somaxconn=65535 net.ipv4.tcp_max_syn_backlog=65535 net.ipv4.ip_local_port_range='1024 65535' net.ipv4.tcp_tw_reuse=1"

# 4) 各阶段（OUT 为结果目录，本轮为 /root/compare-results-head1228）
wsl -u root bash -lc "OUT=/root/compare-results-head1228 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase1.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase4.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228/r256b ROUNDS=5 CONNS=256 DUR=6s bash /mnt/d/LYHarry/wskitnew/tests/compare/run_repeat.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228/r1024 ROUNDS=3 CONNS=1024 DUR=6s bash /mnt/d/LYHarry/wskitnew/tests/compare/run_repeat.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228 CONNS=4096 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase5.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228 CONNS=10000 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase5.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228 STAGES='10000 50000 100000 200000' bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase2.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_phase3.sh"
wsl -u root bash -lc "OUT=/root/compare-results-head1228 SCALE_SPECS='wskit:300000 melody:300000 centrifuge:300000' SETTLE=45 bash /mnt/d/LYHarry/wskitnew/tests/compare/run_scale_light.sh"
```

## 19. 四项热路径优化 A/B 实测（2026-12-29，基线 `11b68d3` → 当前 HEAD）

> 优化项：① writePump 唤醒后循环排空 out 队列（单次最多 16 条）；② queue 唤醒操作移出队列锁；③ queuedBytes 原子操作合并进 jobs 队列锁；④ 无路由时跳过信封扫描/解析。
> 环境：WSL2 Ubuntu，20 vCPU（i5-13500），Go 1.26.5 linux/amd64；客户端与服务端分别运行于独立进程。
> 方法：基准代码见 `tests/bench/bench_opt_test.go`（内存分配/执行效率为进程内口径，CPU 为 `GetProcessTimes`/`getrusage` 测得的进程 CPU）；另用 `tests/compare` 服务端统计端点测服务端单独 CPU/mallocs（`getrusage`）。

### 19.1 专项基准（进程内，5 轮 × 3 次采样取中位数）

| 用例 | 指标 | 基线 | 优化后 | 变化 |
|---|---|---:|---:|---:|
| `BenchmarkOptRecvRawJSONNoRoute`（无路由 JSON 接收） | msg/s | 1,191,136 | 1,192,149 | +0.1% |
| | cpu-ns/msg | 5,904 | 5,475 | **-7.3%** |
| | B/msg / allocs/msg | 616.3 / 3.072 | 613.8 / 3.083 | -0.4% / +0.4% |
| `BenchmarkOptRecvRawText`（纯文本接收） | msg/s | 1,292,502 | 1,314,948 | +1.7% |
| | cpu-ns/msg | 5,041 | 4,923 | **-2.3%** |
| | B/msg / allocs/msg | 620.4 / 3.071 | 620.2 / 3.075 | -0.0% / +0.1% |
| `BenchmarkOptSendConnConcurrent`（单连接 8 生产者并发 Send） | msg/s | 375,231 | 393,078 | **+4.8%** |
| | ns/msg | 2,665 | 2,544 | **-4.5%** |
| | cpu-ns/msg | 6,272 | 6,065 | **-3.3%** |
| | B/msg / allocs/msg | 520.1 / 2.002 | 520.1 / 2.002 | 0% / 0% |
| `BenchmarkOptSendMultiBurst`（32 连接批量突发） | msg/s | 1,677,164 | 1,790,030 | **+6.7%** |
| | ns/msg | 596.2 | 558.6 | **-6.3%** |
| | cpu-ns/msg | 5,284 | 4,639 | **-12.2%** |
| | B/msg / allocs/msg | 525.0 / 2.001 | 530.9 / 2.001 | +1.1% / 0% |

- 信封跳过收益集中在 JSON 接收路径：JSON 接收 cpu-ns/msg **-7.3%**，同结构纯文本接收为 **-2.3%**，差值约 5 个百分点对应无路由跳过信封扫描。
- 写路径收益体现在突发与并发发送：批量突发吞吐 **+6.7%**、CPU **-12.2%**；单连接多生产者并发发送吞吐 **+4.8%**、CPU **-3.3%**（writePump 排空 + 唤醒移出锁 + 出队减少补投令牌）。
- 内存分配强度基本不变：四项用例 B/msg 变化在 ±1% 内，allocs/msg 变化 ≤0.4%。

### 19.2 服务端单进程口径（`tests/compare` 回显，服务端 `cpuSec`/`mallocs` 前后差值）

| 场景 | 指标 | 基线 | 优化后 | 变化 |
|---|---|---:|---:|---:|
| 持续回显：256 连接 / pipeline 8 / 8s / 35B JSON（无路由），3 轮交替中位数 | msg/s | 689,791 | 701,126 | +1.6% |
| | 服务端 CPU µs/msg | 10.564 | 10.216 | **-3.3%** |
| | B/msg / allocs/msg | 525.61 / 2.2900 | 525.65 / 2.2926 | +0.01% / +0.12% |
| 同规模 35B 纯文本回显（无信封可跳过），3 轮中位数 | msg/s | 631,267 | 634,023 | +0.4% |
| | 服务端 CPU µs/msg | 11.405 | 11.203 | **-1.8%** |
| 突发积压：4 连接 × 每条 40,000 条 64B 广播（SendAll 一次性打满 out 队列），6 轮中位数 | msg/s | 1,462,471 | 3,722,526 | **+154.5%** |
| | 服务端 CPU µs/msg | 2.779 | 1.111 | **-60.0%** |
| 1000 连接空载保持（GC 后） | heap/conn | 5.361~5.381 KB | 5.376~5.381 KB | 基本持平（+0.02 KB 内） |
| | 协程/连接 | 2.00 | 2.00 | 持平 |

- 稳态回显下四项优化合计降低服务端 CPU 约 **3.3%**（其中信封跳过在 JSON 场景贡献约 1.5 个百分点，其余来自队列/写协程热路径），吞吐提升约 **1.6%**；0 丢失、0 错误。
- 突发积压场景更直接体现 writePump 循环排空的价值：服务端 CPU 降至约 40%、单轮突发吞吐提升约 2.5 倍；该场景队列存在万级积压，属于优化收益上限，不代表常规低积压回显。
- 内存占用：`queue` 结构体由 56B 增至 64B（新增 `bytes` 字段），移除 `Conn.queuedBytes` 后 `Conn` 结构体仍为 304B（差值被原有对齐填充吸收）；实测每连接 heap/协程数与分配率均无可见变化。本次四项优化**不带来内存占用收益，也无回归**。

### 19.3 复现（专项基准）

```powershell
# 优化后（当前 HEAD）：在 tests/bench 下运行
cd tests/bench
go test -run '^$' -bench 'BenchmarkOpt' -benchtime=3x -count=3 -timeout 20m

# 基线对照（从仓库根目录执行）：用 11b68d3 建独立 worktree 并复制基准与依赖清单
$base = Join-Path $env:TEMP 'wskit-base'
git worktree add --detach $base 11b68d3
Copy-Item tests\go.mod, tests\go.sum "$base\tests\"   # go.sum 被 .gitignore 忽略，需从工作区复制
Copy-Item tests\bench\bench_opt_test.go, tests\bench\cpu_windows.go, tests\bench\cpu_unix.go "$base\tests\bench\"
Push-Location "$base\tests\bench"
go test -run '^$' -bench 'BenchmarkOpt' -benchtime=3x -count=3 -timeout 20m
Pop-Location
git worktree remove --force $base
```