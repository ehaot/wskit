# wskit 基准测试结果

> 最后更新：2026-12-30，对应代码 HEAD `4d71c5e`。
>
> 数据来源：`tests/bench/`（进程内基准与容量测试）、`tests/compare/`（Docker 分容器三方对比）、`tests/load/`（大规模连接与关闭流程压测）。
>
> **阅读说明**
>
> - 第 2 节为最新一次完整三方对比（2026-12-28，HEAD `11b68d3`）；第 3 节为之后在基线 `11b68d3` 上落地的四项热路径优化 A/B（2026-12-29，当前 HEAD），尚未重跑完整三方对比。
> - 第 4 节为 2026-12-08 的进程内基线数据（客户端与服务端同进程），仅用于观察框架分发与分配开销；容量、内存与三方对比结论以第 2 节为准。
> - 第 5 节保留早期大规模压测中的关闭流程验证结论；最新连接容量与内存以第 2.4 节为准。
> - 历史多次优化迭代的对比结果已删除，仅保留最新有效结果。

## 1. 测试环境与口径

### 1.1 分容器三方对比环境（第 2、3 节）

| 项 | 值 |
|---|---|
| 宿主 | WSL2 Ubuntu，20 vCPU（i5-13500），15.45 GiB 内存 |
| 容器 | Docker 自定义 bridge 网络；服务端/客户端独立容器，`--ulimit nofile=1048576` |
| 内核参数 | `net.netfilter.nf_conntrack_max=1048576`、`net.core.somaxconn=65535`、`net.ipv4.tcp_max_syn_backlog=65535`、`net.ipv4.ip_local_port_range=1024 65535`、`net.ipv4.tcp_tw_reuse=1` |
| 编译 | Go 1.26.5，`GOOS=linux GOARCH=amd64 CGO_ENABLED=0`，静态二进制 `scratch` 镜像 |
| 负载 | 35B 合法 JSON：`{"hello":"wskit","n":1234567890}` |
| 回显链路 | wskit：`OnMessage` 中 `c.Send`；melody：`HandleMessage` 中 `s.Write`；centrifuge：JSON 协议 `RPC method=echo`，`OnRPC` 中 `RPCReply{Data:e.Data}` |
| 客户端 | gorilla/websocket（wskit/melody 原始文本回显）；centrifuge 使用最小 JSON 协议客户端（含 connect、RPC、空命令 ping/pong 处理、按行解析批量回包） |
| 配置 | 除特别注明外均使用框架默认值（见 1.2） |
| 采集 | 服务端 `/stats`（`runtime.GC`×2 后读取 HeapAlloc/StackInuse/Sys/Goroutines/TotalAlloc/Mallocs/`rusage` CPU 秒）、`docker stats` RSS、客户端回包统计 |

- 每个框架只启动 **1 个服务端容器**，客户端按规模使用 1~12 个容器（每容器独立源 IP，单容器最多 25,000 连接，突破单机临时端口上限）。
- 三方对比为单机模式，不使用 Redis broker/registry。

### 1.2 当前代码默认配置与实现要点

当前 `Config` 默认值（`config.go`）：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `ReadLimit` | 512 KiB | 单条消息字节上限，超限断开连接 |
| `PingPeriod` | 30s | 服务端 PING 周期，同时驱动注册表续期；必须小于 `ReadDeadline` |
| `ReadDeadline` | 60s | 读超时，只由 PING / PONG 刷新 |
| `WriteDeadline` | 10s | 单次写超时 |
| `CloseTimeout` | 10s | 优雅关闭等待 jobs 排空的上限，超时降级为强制关闭 |
| `SendQueueSize` | 256 | 每连接发送队列最大长度，按需增长至该上限 |
| `HandlerQueueSize` | 256 | 每连接待处理消息队列最大长度，按需增长至该上限 |
| `HandlerQueueBytes` | 4 MiB | 每连接待处理消息累计字节上限，`-1` 表示只按条数限制 |
| `HandlerConcurrency` | 2 | 每连接最大并发消费 handler 数，最大 64 |
| `RenewMismatchEvictAfter` | 4 | 集群连接连续续期未命中多少次后驱逐，小于 1 回退默认值 |

实现要点（与测试口径直接相关）：

- **每连接常驻协程**：每条连接固定 `readPump` + `writePump` 2 个协程；handler 由按需拉起的弹性 worker 执行——`readPump` 入队后调用 `tryAcquireSlot`，在 `HandlerConcurrency` 上限内启动 `consumeJobs`，队列排空即释放槽位并退出，空闲连接不保留 worker（`conn.go`）。
- **按需增长队列**：`out`（`SendQueueSize`）与 `jobs`（`HandlerQueueSize` + `HandlerQueueBytes`）均为按需增长队列，首次入队才分配（初始 8 槽）、2 倍扩容至上限；`jobs` 排空后收缩，`out` 在连续多个心跳周期无写出且为空时收缩（`queue.go`、`conn.go`）。
- **写路径**：`writePump` 一次唤醒后单轮最多连续写出 16 条（`maxDrain=16`），达到上限且仍有积压时补投唤醒令牌；队列非空唤醒 `wakeNotEmpty` 在队列锁外执行（`conn.go`、`queue.go`）。
- **队列字节上限**：`jobs` 队列在同一把锁内维护条数、累计字节与待处理计数；超限按慢消费者以 4003 关闭连接（`queue.go`、`conn.go`）。
- **信封解析**：路由表为空时所有文本帧直接走 `OnMessage`，跳过信封扫描；注册路由后才执行 `decodeEnvelope` / `hasRoute`（`conn.go`、`envelope.go`、`router.go`）。

### 1.3 进程内基准环境（第 4 节）

| 项 | 值 |
|---|---|
| Go | go1.26.5 windows/amd64 |
| CPU | 13th Gen Intel(R) Core(TM) i5-13500，逻辑核 20，GOMAXPROCS=20 |
| 时钟分辨率 | 约 0.5ms（虚拟化环境；用例单轮负载均 >10ms） |
| 压测方式 | 客户端与服务端同进程，两侧都用 gorilla/websocket |
| 消息 payload | 文本/二进制 64B；路由格式额外加 `{"route":"/bench","data":...}` 信封 |
| 并发规模 | 接收/发送 32 连接；慢 handler 8 连接；集群双节点各 16 连接 |
| 队列配置 | 吞吐用例 `HandlerQueueSize=8192`；慢 handler 用例显式 `HandlerConcurrency=4`；其余使用库默认值 |
| 动态端口 | Windows 默认 49152~65535，共 16384 个 |

### 1.4 功能点覆盖

| 功能点 | 用例 |
|---|---|
| 连接升级/建连 | `BenchmarkUpgrade` |
| 原始文本接收 | `BenchmarkRecvRawText` |
| 原始 JSON 接收（信封识别） | `BenchmarkRecvRawJSON` |
| 路由格式接收 | `BenchmarkRecvRouted` |
| 二进制接收 | `BenchmarkRecvBinary` |
| 慢 handler + 并发 worker | `BenchmarkRecvRoutedSlow`（`HandlerConcurrency=4`）、`TestHandlerConcurrencyScaling`（1/2/4/16/64） |
| 单连接发送 | `BenchmarkSendConn` |
| 广播发送 | `BenchmarkSendAll` |
| 按用户多 tab 发送 | `BenchmarkSendUserMultiTab` |
| 多连接批量发送 | `BenchmarkSendMultiConn` |
| 批量发送失败路径 | `BenchmarkSendMultiConnOffline1k`、`BenchmarkSendMultiConnOffline10k` |
| 连接级自定义数据 | `BenchmarkConnKV` |
| 集群跨节点单发 | `BenchmarkRedisClusterSendConn` |
| 集群按用户发送 | `BenchmarkRedisClusterSendUser` |
| 集群跨节点广播 | `BenchmarkRedisClusterSendAll` |
| Redis 注册表 | `BenchmarkRedisRegistryRegisterUnregister`、`LookupByConnID`、`LookupByUser`、`Renew` |
| Redis 顶替路径对照 | `BenchmarkRedisRegistryTakeLegacy`、`TakeLua`、`RegisterEvict` |
| 热路径专项基准 | `BenchmarkOptRecvRawJSONNoRoute`、`BenchmarkOptRecvRawText`、`BenchmarkOptSendConnConcurrent`、`BenchmarkOptSendMultiBurst` |
| 每连接内存 | `TestMemoryPerConnection` |
| 最大连接数 | `TestMaxConnections` |
| 并发扩展性 | `TestConcurrencyScaling` |
| 必需参数输出 | `TestParams` |
| 与 melody 进程内对比 | `BenchmarkCompareEcho`、`TestCompareThroughput`、`TestCompareMemoryPerConnection`、`TestCompareMaxConnections` |
| 三方分容器对比 | `tests/compare/`（`server/`、`client/`、`run_phase*.sh`、`run_repeat.sh`、`run_scale_light.sh` 等） |

### 1.5 常用运行命令

```powershell
cd tests/bench
go test -run '^$' -bench . -benchtime=1x -count=3 -timeout 20m
go test -run '^$' -bench 'BenchmarkOpt' -benchtime=3x -count=3 -timeout 20m
go test -run 'TestParams|TestMemoryPerConnection|TestConcurrencyScaling|TestHandlerConcurrencyScaling' -v -count=1
$env:BENCH_MAX_CONNS='10000'; go test -run TestMaxConnections -v -count=1
```

## 2. 最新三方对比：wskit vs melody vs centrifuge（2026-12-28，HEAD `11b68d3`）

> 被测代码：wskit HEAD `11b68d3`（弹性单连接 worker + out/jobs 队列空闲收缩）；melody `D:\SourceCode\melody`（f26c4a5）；centrifuge `D:\SourceCode\centrifuge`（c455926）。
> 环境与方法见 1.1。256 连接吞吐/CPU/分配为 5 轮交替中位数，1024 连接为 3 轮交替中位数，其余为独立测得；常规负载全部 `missing=0 / writeErrs=0 / readErrs=0`。
> 当前 HEAD `4d71c5e` 在 `11b68d3` 基础上追加了第 3 节四项热路径优化，尚未重跑完整三方对比；本节仍是最新完整三方数据。

### 2.1 单连接一问一答延迟（3000 次，预热 100 次，35B JSON）

| 实现 | mean | p50 | p90 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|---:|
| wskit | **66.3 µs** | **61** | **82** | **135** | **265** | 416 |
| melody | 68.3 µs | 63 | 83 | 154 | 319 | **384** |
| centrifuge | 77.2 µs | 69 | 108 | 177 | 277 | 604 |

单位 µs，包含客户端写帧 + 网络往返 + 服务端回显 + 客户端读帧。wskit 的 mean/p50/p90/p99/p99.9 均为最低，仅 max 略高于 melody。

### 2.2 持续回显吞吐（pipeline=8，0 错误 0 丢失）

| 连接数 / 方式 | wskit msg/s | melody msg/s | centrifuge msg/s |
|---|---:|---:|---:|
| 16（单轮 8s） | 312,649 | **330,659** | 305,551 |
| 64（单轮 8s） | 405,960 | **429,516** | 403,143 |
| 256（5 轮中位，6s） | 492,491（480,617~499,654） | **522,943**（512,775~538,852） | 514,531（501,644~537,804） |
| 1024（3 轮中位，6s） | 567,970（553,961~568,792） | **580,584**（565,672~600,587） | 534,550（533,556~551,877） |
| 4096（单轮 8s） | 530,363 | **549,806** | 514,486 |
| 10,000（单轮 8s） | **492,464** | 475,285 | 480,855 |

- 总体仍是 **melody 略高、wskit 与 centrifuge 同档**：256 连接 wskit 比 melody 低 5.8%、比 centrifuge 低 4.3%；1024 连接 wskit 反超 centrifuge 6.3%、比 melody 低 2.2%；4096 连接比 melody 低 3.5%、反超 centrifuge 3.1%；10,000 连接单轮略高于两者（差距在噪声区间内，三家均 0 错误）。
- 相对固定每连接 2 worker 版本（HEAD `9bc8fff`）：256 中位 481,826 → 492,491（+2.2%），1024 中位 521,693 → 567,970（+8.9%），吞吐不降反升。

### 2.3 代码执行效率与内存分配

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

### 2.4 内存占用、最大连接数（GC 后）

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
- **内存对比**：wskit 300k RSS 比 centrifuge 低 **32.8%**、比 melody 低 **39.8%**，堆/连接与协程数均最低。相对固定 2 worker 版本（HEAD `9bc8fff`）：300k RSS 由 7.391 GiB 降至 5.362 GiB（**-27.5%**），堆/连接由 7.02 KB 降至 5.38 KB，空载协程由 4.00 个/连接降回 2.00 个/连接，重新夺回明显的内存密度优势。

### 2.5 高并发与突发峰值容灾（默认配置，500 连接场景）

| 场景 | 目标消息 | wskit | melody | centrifuge |
|---|---:|---|---|---|
| 500 × 32 | 16,000 | 0 丢失 | 0 丢失 | 0 丢失 |
| 500 × 200 | 100,000 | 0 丢失 | 0 丢失 | 0 丢失 |
| 500 × 500 | 250,000 | 丢失 **77.5%**（完成 5.58 万，4003×370，readErrs 381，writeErrs 24） | 丢失 **32.8%**（静默丢弃，0 断连） | **0 丢失** |
| 500 × 1000 | 500,000 | 丢失 **90.0%**（完成 4.64 万，4003×434、1006×3，readErrs 469，writeErrs 85） | 丢失 **58.9%**（静默丢弃，0 断连） | **0 丢失** |
| 10,000 × 50 | 500,000 | **0 丢失** | **0 丢失** | **0 丢失** |
| 500 × 1000（调大队列 `-queue 1024 -sendq 1024`） | 500,000 | **0 丢失** | **0 丢失** | **0 丢失**（该参数不生效，仍为默认配置） |

- 默认配置下：中等峰值 500×200 与高并发峰值 10,000×50 三者均 0 丢失；单连接千级瞬时突发时 **centrifuge 默认容灾最好（0 丢失）**，melody 静默丢弃约 33%~59%，wskit 对慢消费者主动 4003 断开（500 条连接中 370~434 条被关闭），虽不静默丢数据但牺牲连接。调大 `HandlerQueueSize`/`SendQueueSize` 到 1024 后三者均 0 丢失。
- 相对固定 2 worker 版本：wskit 默认极端突发丢失率由 87.1%/92.1% 略降至 77.5%/90.0%，定性结论不变（单连接 worker 读路径不受全局锁限速，会更快触达队列上限）；业务若存在单连接千级突发应显式调大 `HandlerQueueSize`/`SendQueueSize`。

### 2.6 结论：最新代码能否超过 melody / centrifuge

| 指标 | 结论 |
|---|---|
| 支持的最大连接数 | 三者均实测 30 万；wskit 单连接 RSS **18.74 KB** 最低（centrifuge 27.90 / melody 31.11 KB），同等内存理论连接上限最高（**可超过**，但 15 GiB 本机无法验证 100 万） |
| 支持的最大并发处理 | 默认每连接 2 个消费槽位，慢 handler 吞吐 **2.09~2.13×** melody/centrifuge（**可超过**）；10,000 连接持续回显 0 错误，常规并发三家同档 |
| 单连接执行延迟 | wskit 66.3 µs < melody 68.3 < centrifuge 77.2，mean/p50/p90/p99/p99.9 均最低（**可超过**），max 略高 |
| 单消息 CPU 效率 | 256 连接 15.37 µs 略高于 melody 13.80 / centrifuge 13.55；1024 连接 14.66 优于 centrifuge 15.03、略逊 melody 13.87；10,000 连接 18.57 优于 melody 19.47 但高于 centrifuge 16.66（**未全面超过**） |
| 内存占用 | 200k/300k RSS 均为最低（300k 5.362 GiB vs 7.984/8.902 GiB，低 **32.8%/39.8%**），堆与协程数最低（**显著超过**） |
| 内存分配 | 2.30~2.46 allocs / 527~569B，显著优于 centrifuge（8.42~8.61 allocs / 574~619B）；相对 melody（2.01~2.18 allocs）略高约 0.3 次/消息（**超过 centrifuge，与 melody 基本持平略逊**） |
| 吞吐量 | 256/1024 中位 492,491 / 567,970 msg/s：1024、4096 上超过 centrifuge，256 与 10,000 连接与 centrifuge 同档；相对 melody 256/1024/4096 仍低 2.2%~5.8%，10,000 单轮高 3.6%（**未稳定超过 melody，整体仍为 melody > wskit ≈ centrifuge**） |
| 高并发/突发峰值容灾 | 500×200 与 10,000×50 三者 0 丢失；500×500/1000 默认 wskit 丢失 77.5%/90.0%（4003 断连），弱于 melody（静默丢 32.8%/58.9%）与 centrifuge（0 丢失）；调大队列 1024 后三者均 0 丢失（**默认极端突发未超过，可调优追平**） |

**总体判断**：当前代码在 **最大连接密度/内存占用、单连接并发处理、单连接延迟、建连与常规并发稳定性、内存分配（相对 centrifuge）** 上占优；在 **稳态峰值吞吐（相对 melody）、单消息 CPU 效率、极端单连接突发默认容灾** 上仍未全面超过 melody/centrifuge，整体定位仍为 **melody 吞吐略高、wskit 内存与并发能力最强、centrifuge 综合居中且默认突发缓冲最宽松**。

### 2.7 复现方式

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

## 3. 热路径优化 A/B（2026-12-29，基线 `11b68d3` → 当前 HEAD `4d71c5e`）

> 优化项：① `writePump` 唤醒后循环排空 out 队列（单次最多 16 条）；② queue 唤醒操作移出队列锁；③ queuedBytes 原子操作合并进 jobs 队列锁；④ 无路由时跳过信封扫描/解析。
> 背景：CPU profile 显示稳态回显中写 syscall 占服务端 CPU 约 60%，是最大热点；同时队列锁与唤醒存在竞争。本轮聚焦写协程排空、队列锁与字节计数、无路由信封跳过。
> 环境：WSL2 Ubuntu，20 vCPU（i5-13500），Go 1.26.5 linux/amd64；客户端与服务端分别运行于独立进程。
> 方法：基准代码见 `tests/bench/bench_opt_test.go`（内存分配/执行效率为进程内口径，CPU 为 `GetProcessTimes`/`getrusage` 测得的进程 CPU）；另用 `tests/compare` 服务端统计端点测服务端单独 CPU/mallocs（`getrusage`）。

### 3.1 优化内容与代码位置

| 项 | 改动 | 代码位置 |
|---|---|---|
| ① | `writePump` 唤醒后循环排空 out 队列，单次最多 16 条；达到上限且仍有积压时补投唤醒令牌，避免饿死心跳与关闭通知 | `conn.go` `writePump`（`maxDrain = 16`） |
| ② | 队列唤醒操作移出队列锁：锁内完成入队，解锁后再调用 `wakeNotEmpty` | `queue.go` `tryPush`、`pushForce` |
| ③ | 队列累计字节 `bytes` 随队列锁维护，入队时一次加锁完成条数与字节上限检查，出队时释放字节额度 | `queue.go` `tryPush`/`tryPop`；`conn.go` `readPump` 传入 `HandlerQueueBytes` |
| ④ | 路由表为空时跳过信封扫描与解析，所有文本帧直接走 `OnMessage` | `conn.go` `dispatch` 先判断 `hub.router.empty()`；`envelope.go` `hasRoute`/`decodeEnvelope` |

### 3.2 专项基准（进程内，5 轮 × 3 次采样取中位数）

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

### 3.3 服务端单进程口径（`tests/compare` 回显，服务端 `cpuSec`/`mallocs` 前后差值）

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

### 3.4 复现（专项基准）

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

## 4. 单机进程内基准（2026-12-08 基线）

> 以下为 2026-12-08 在 Windows 本机测得，客户端与服务端同进程，配置见 1.3。同进程口径受客户端 syscall 与 Windows 动态端口限制，仅用于观察框架分发/分配开销；最新容量、内存与三方对比见第 2 节。

### 4.1 单机接收吞吐（32 连接 × 每条 1000 条，取 3 次中位数）

| 消息格式 | 处理路径 | msg/s | ns/msg | B/msg | allocs/msg |
|---|---|---:|---:|---:|---:|
| 原始文本 | `OnMessage` | 303,543 | 3,294 | 572 | 3.01 |
| 原始 JSON（无 route） | `OnMessage`（需先判信封） | 297,901 | 3,357 | 769 | 6.01 |
| 路由格式 | 路由器 + `Handle` | 293,211 | 3,411 | 969 | 11.01 |
| 二进制 | `OnBinaryMessage` | 324,490 | 3,082 | 569 | 3.01 |
| 慢 handler（200µs） | 路由 + `HandlerConcurrency=4` | 56,108 | 17,725 | 974 | 11.06 |

观察：

- 四种格式吞吐基本同量级（29~32 万 msg/s），瓶颈在压测客户端 syscall 与 TCP 收发，而不是库内分发。
- JSON 消息比纯文本多 3 次分配、约 +200B；路由格式再多 5 次分配、约 +400B（信封解析 + RawMessage 拷贝 + 路由查找），但未体现为吞吐下降。
- 慢 handler 场景由每连接最多 4 个并发 worker 消费，8 连接时约 5.6 万 msg/s，符合 `并发数 / 单条耗时` 的量级。

### 4.2 单机发送吞吐（32 连接，取 3 次中位数）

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

### 4.3 并发扩展性

固定每条连接 1000 条原始文本消息（`HandlerConcurrency=4`）：

| 连接数 | 消息总数 | 耗时 | 吞吐 | ns/msg |
|---:|---:|---:|---:|---:|
| 1 | 1,000 | 10.8ms | 92,525 msg/s | 10,808 |
| 4 | 4,000 | 14.6ms | 274,106 msg/s | 3,648 |
| 16 | 16,000 | 48.8ms | 327,741 msg/s | 3,051 |
| 64 | 64,000 | 200.9ms | 318,553 msg/s | 3,139 |
| 256 | 256,000 | 838.1ms | 305,457 msg/s | 3,274 |

结论：单连接受 TCP 往返/窗口限制只有约 9 万 msg/s；4 连接即接近饱和，16 连接达到峰值约 32.8 万 msg/s，之后维持 30 万左右（客户端同进程压测的 syscall 上限）。

慢 handler（200µs）× 8 连接 × 每条 100 条，调整 `HandlerConcurrency`（当前默认 2，用例覆盖 1/2/4/16/64；下表为早期 1/4/16/64 实测）：

| HandlerConcurrency | 耗时 | 吞吐 | ns/msg |
|---:|---:|---:|---:|
| 1 | 61.6ms | 12,985 msg/s | 77,014 |
| 4 | 16.8ms | 47,575 msg/s | 21,019 |
| 16 | 6.7ms | 118,606 msg/s | 8,431 |
| 64 | 4.0ms | 199,164 msg/s | 5,021 |

结论：慢 handler 下吞吐随 worker 数近似线性增长（1→4 约 3.7×，1→16 约 9.1×）；worker 按需拉起且受每连接 `HandlerConcurrency` 上限约束，需按业务权衡并发与 CPU 占用。

### 4.4 集群模式（真实 Redis）

> 集群基准基于 `redisx`（Redis 注册表 + Pub/Sub 转发器），原内存模拟实现已移除。
> 环境：本机 Redis（`127.0.0.1:6379`），`-benchtime=100x`。
> 结果为「框架 + go-redis 编解码 + 网络 RTT + 客户端回显」口径，需与 4.2 本机数据分开解读。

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

## 5. 大规模连接与关闭流程验证（2026-12-08，`tests/load`）

> 最新连接容量、内存与三方对比见第 2.4 节（2026-12-28，30 万连接）。本节仅保留早期 WSL2 + Docker 分容器压测中关于关闭流程与慢消费者保护的验证结果；该轮基于早期固定 worker 版本（10 万~20 万规模），关闭行为与当前 `close.go` 一致。

| 操作 | 实测 |
|---|---|
| 10 万连接全量 `Hub.Remove`（优雅关闭） | 约 **4s** 归零，全部收到 **4001**，0 个 1006 |
| 17.5 万连接全量 Remove（200k 场景，25k 已因客户端 hold 到期自行退出） | 约 **8s** 归零，全部收到 **4001** |
| 10 万连接 `Hub.Close`（SIGTERM） | 10s 关闭窗口内服务端退出，全部收到 **1001**，0 个 1006 |
| 慢消费者保护（约 3 万连接被断开） | 关闭码只有 **4003**，0 个 1006 |
| 2,000,000 条消息投递 + 客户端退出后优雅排空 | 约 **7s** 全部处理完，**0 丢失**（`received` 差值精确等于 2,000,000） |

`tests/load` 已提供 `/broadcast`、`/removeall` 控制端点和客户端关闭码统计（`closeCodes`），可复现上述压测：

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

## 6. 注意事项

- **必须加 `-run '^$'` 跑基准**：`go test -bench .` 会同时执行 `TestXxx` 容量用例，既耗时又会产生上万连接。
- **时钟分辨率约 0.5ms**：单轮负载过小会出现 `elapsed=0`、`msg/s=+Inf`；bench 已按单轮 >10ms 设计。
- **TIME_WAIT**：若由客户端主动关闭，每轮连接都会占用临时端口约 2 分钟。bench 统一采用「先停服务端、再关客户端」，并把最大连接数用例改为分批 `Hub.Remove` 拆除，避免端口耗尽与线程风暴。
- **集群基准的连接配置**：`tests/bench` 已内置本机 Redis 连接（`127.0.0.1:6379`，密码 `reids123.`），连不上时自动 Skip；`tests` 下的集群功能测试读取 `WSKIT_BENCH_REDIS_ADDR` / `WSKIT_BENCH_REDIS_PASSWORD`。当前实现只支持单机/主从 Redis，不支持 Redis Cluster（Lua 会跨槽）。
- **规模参数**：`BENCH_MAX_CONNS`（默认 5000）、`BENCH_MEM_CONNS`（默认 1000）、`BENCH_HANDLER_CONC`（默认 4）、`BENCH_SEND_QUEUE`（默认 256）、`BENCH_HANDLER_QUEUE_BYTES`（支持 `-1` 禁用字节上限）、`BENCH_COMPARE_MEM_CONNS`（默认 1000）、`BENCH_COMPARE_MAX_CONNS`（默认 1000）。
- **30 万连接压测**：`nf_conntrack_max` 默认 262144 会在约 25 万连接处限制新连接，需先调到 1048576；大连接规模下可用 `/stats?light=1` 跳过 `runtime.ReadMemStats` 的 STW 栈扫描。
