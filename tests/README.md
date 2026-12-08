# tests 测试指南

> 最后更新：2026-12-08。本目录是独立 Go 模块（`module tests`，通过 `replace` 指向仓库根与 `../redisx`）。

本目录包含三类内容：

1. **单元 / 功能测试**：本目录 `*_test.go`，服务端用 `httptest`，客户端用 gorilla/websocket，同进程运行。
2. **基准 / 容量测试**：`bench/`，结果与结论见 [bench/RESULTS.md](bench/RESULTS.md)。
3. **独立进程压测工具**：`load/`，服务端与客户端分进程/分容器部署，用于突破单机端口限制。

## 1. 目录与测试分类

共 81 个 `Test`（73 功能/单元 + 8 容量）与 24 个 `Benchmark`。

| 文件 | 类型 | 覆盖点 |
|---|---|---|
| `unit_api_test.go` | 单元 | Message 构造、ConnMeta.SlotKey、错误与关闭码、Conn 访问器、关闭原因 UTF-8 截断、重复关闭幂等、Context.Bind、路由覆盖 |
| `unit_envelope_test.go` | 单元 | `{"route":...}` 信封快速识别（大小写/空白/非法 JSON/嵌套等） |
| `unit_forwarder_test.go` | 单元 | 跨节点发送、upgrade 时 kick、批量转发拆分、`handleForwarded`、NodeID 变更后重新订阅 |
| `feature_test.go` | 功能 | 认证/Origin 拒绝、Hook、路由与分组、应用层心跳、Conn KV、发送格式与全部 Send API、多端/多 tab、单连顶替（4000）、优雅关闭（排空回复、IsClosing/IsSendClosed、CloseTimeout）、慢消费者（4003）、ReadLimit（1009）、worker 并发与 panic 恢复 |
| `feature_extra_test.go` | 功能 | 控制帧 PING/PONG、读超时、Hub.Close 超时、HandlerQueueBytes 上限与禁用、Hook panic 恢复、OnError、日志注入、发送边界、连接快照、NodeID 本地语义、关闭后 Upgrade |
| `feature_envelope_test.go` | 功能 | 路由 `data` 在不同帧之间不被复用（零拷贝安全） |
| `feature_cluster_test.go` | 集群（真实 Redis） | 跨节点发送、跨节点 kick、续期未命中驱逐（4002）、续期被顶替、NodeID |
| `feature_redisx_test.go` | 集群（真实 Redis） | 注册表注册/注销/顶替/匿名/陈旧清理、Renew 丢失/被顶替/索引缺失/补写自愈、Pub/Sub 转发、Option |
| `bench/bench_test.go` | 基准 | 接收吞吐（原始文本/JSON/路由/二进制/慢 handler）、发送吞吐（Conn/All/User 多 tab/MultiConn/离线）、建连、ConnKV |
| `bench/bench_scale_test.go` | 容量 | 每连接内存、最大连接数、连接数扩展性、HandlerConcurrency 扩展性 |
| `bench/bench_compare_test.go` | 对比 | 与 melody 的吞吐/内存/最大连接对比 |
| `bench/bench_redis_test.go` | 基准（真实 Redis） | 跨节点单发/按用户/广播、注册表各操作（含 Evict、Lua/legacy 对比） |
| `load/main.go` | 压测工具 | 服务端 `/ws`、`/stats`、`/broadcast`、`/removeall`；客户端支持建连保持、定量/定时/限速发送、关闭码统计 |

## 2. 运行方式

在 `tests` 目录下执行：

```powershell
# 全量（包含 bench 下的容量 Test，耗时较长）
go test ./... -count=1

# 单元 / 功能
go test . -run '^TestUnit' -v
go test . -run '^TestFeature' -v
```

Redis 相关用例（`feature_cluster_test.go`、`feature_redisx_test.go`）在未配置地址时自动 **Skip**：

```powershell
$env:WSKIT_BENCH_REDIS_ADDR='127.0.0.1:6379'
$env:WSKIT_BENCH_REDIS_PASSWORD='<password>'
go test . -count=1 -v
```

race 检测（需要 CGO 与 gcc，Windows 无 gcc 时可在 WSL 下执行）：

```bash
CGO_ENABLED=1 go test . -race -count=1
CGO_ENABLED=1 go test ./bench -race -count=1
```

基准测试（**必须加 `-run '^$'`**，否则会同时执行容量用例并建立上万连接）：

```powershell
go test ./bench -run '^$' -bench . -benchtime=1x -count=1
```

容量用例：

```powershell
$env:BENCH_MAX_CONNS='10000'; go test ./bench -run 'TestMaxConnections' -v
$env:BENCH_MEM_CONNS='1000';  go test ./bench -run 'TestMemoryPerConnection' -v
go test ./bench -run 'TestConcurrencyScaling|TestHandlerConcurrencyScaling|TestParams' -v
```

## 3. 环境变量

| 变量 | 默认 | 说明 |
|---|---:|---|
| `WSKIT_BENCH_REDIS_ADDR` | 空（Skip） | `tests` 下 Redis 集群/注册表用例的地址 |
| `WSKIT_BENCH_REDIS_PASSWORD` | 空 | Redis 密码 |
| `BENCH_MAX_CONNS` | 5000 | `TestMaxConnections` 建连上限 |
| `BENCH_MEM_CONNS` | 1000 | `TestMemoryPerConnection` 连接数 |
| `BENCH_HANDLER_CONC` | 4 | `TestConcurrencyScaling` 的 worker 数 |
| `BENCH_SEND_QUEUE` | 256 | 发送队列规模（部分用例） |
| `BENCH_COMPARE_MAX_CONNS` | 1000 | 与 melody 对比的最大连接数 |
| `BENCH_COMPARE_MEM_CONNS` | 1000 | 与 melody 对比的每连接内存连接数 |

> `bench/bench_redis_test.go` 内置本机 Redis 连接（`127.0.0.1:6379`），同样连不上时自动 Skip；当前实现只支持单机/主从 Redis，不支持 Redis Cluster（Lua 会跨槽）。

## 4. 结果与最近一次执行

结果文档统一在 **[bench/RESULTS.md](bench/RESULTS.md)**：

- 第 1–10 节：同进程基准（吞吐、分配、内存、扩展性、melody 对比）。
- 第 11 节：WSL2 + Docker 分容器大规模压测（20 万连接、约 30KB/连接、约 100 万 msg/s、关闭码 4001/1001/4003 无 1006）。
- 第 12 节：优化前后基准对比（历史快照 `d46c5d0` → `d0652ab`）。

最近一次全量执行（2026-12-08）：

| 项目 | 结果 |
|---|---|
| `go test ./...`（Redis 开启） | 73 个 Test + 8 个容量 Test 全部通过，0 Skip / 0 Fail |
| race（WSL，CGO） | `tests` 与 `tests/bench` 均通过 |
| 关闭流程专项 ×100 | SlowConsumer / QueueBytes / ReplacedFlush / GracefulDrain / CloseTimeout / Remove / HubClose 等稳定通过 |
| 大规模压测 | 20 万连接建立；2M 条消息 0 丢失；10 万 Remove≈4s、100k Hub.Close 全部 1001、慢消费者约 3 万全部 4003 |

## 5. 压测工具 `tests/load`

```bash
# 交叉编译（在 tests 目录）
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o load_linux ./load

# 服务端
./load_linux -mode server -addr :9000 -conc 1 -queue 64

# 客户端（可放进多个容器，各自独立 IP）
./load_linux -mode client -url ws://<server>:9000/ws -conns 25000 -hold 100s

# 观测与操作
curl http://<server>:9000/stats
curl 'http://<server>:9000/broadcast?size=64'
curl http://<server>:9000/removeall
```

- `-rate <n>`：每连接每秒消息数；已按速率反推 tick 间隔并用浮点额度累计，任意速率（含 <1000/s）准确，`>=1000` 时保持 1ms 小批量以避免限速本身触发慢消费者保护。
- 客户端退出时会输出 `closeCodes` 直方图，用于验证关闭帧是否按预期送达（4000/4001/4002/4003/1001）。
- 容器部署需 `--ulimit nofile=1048576`，宿主机调大 `somaxconn`、`ip_local_port_range`；同网段容器间应关闭 NAT 以保留独立源 IP。

## 6. 约定

- Redis 不可用时相关用例 Skip 而非失败；CI 未起 Redis 时全量测试仍为绿色。
- 拆连接统一“先停服务端、再关客户端”，避免客户端 TIME_WAIT 占满临时端口。
- 关闭码断言为精确值：慢消费者必须收到 4003，不再容忍 1006（该竞态已在关闭流程重构中修复）。
