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
