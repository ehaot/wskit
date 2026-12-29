// 面向四项热路径优化的专项 A/B 基准
//
// 对应优化（基线 11b68d3 → 当前）：
//   - writePump 唤醒后循环排空 out 队列（单次最多写 16 条）
//   - queue 把唤醒操作移出队列锁
//   - queuedBytes 原子计数合并进 jobs 队列锁
//   - 路由表为空时跳过信封扫描/解析
//
// 用例：
//   - BenchmarkOptRecvRawJSONNoRoute  无路由时接收 JSON（信封跳过收益）
//   - BenchmarkOptRecvRawText         接收纯文本（队列锁/字节计数/入出队热路径）
//   - BenchmarkOptSendMultiBurst      批量广播突发积压（writePump 排空 + 唤醒移出锁）
//   - BenchmarkOptSendConnConcurrent  单连接多生产者并发发送（队列锁与唤醒竞争）
//
// 指标说明：
//   - msg/s、ns/msg：执行效率（吞吐与单条耗时，含同进程压测客户端）
//   - cpu-ns/msg：进程 CPU 时间/消息（用户态+内核态，含压测客户端；两侧客户端一致，
//     差值为服务端收益）
//   - B/msg、allocs/msg：内存分配强度
//
// 运行方式（在 tests/bench 下）：
//
//	go test -run '^$' -bench 'BenchmarkOpt' -benchtime=3x -count=3 -timeout 20m
package bench

import (
	"runtime"
	"sync"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// optJSONPayload 是不含 route 字段的多字段 JSON，放大信封扫描的差异
var optJSONPayload = []byte(`{"a":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","b":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","c":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}`)

func reportOpt(b *testing.B, total int64, elapsed time.Duration, cpuSec float64, ms0, ms1 runtime.MemStats) {
	b.Helper()
	if total <= 0 || elapsed <= 0 {
		b.Fatalf("采样异常：total=%d elapsed=%v（单轮耗时需远大于时钟分辨率）", total, elapsed)
	}
	b.ReportMetric(float64(total)/elapsed.Seconds(), "msg/s")
	b.ReportMetric(float64(elapsed.Nanoseconds())/float64(total), "ns/msg")
	b.ReportMetric(cpuSec*1e9/float64(total), "cpu-ns/msg")
	b.ReportMetric(float64(ms1.TotalAlloc-ms0.TotalAlloc)/float64(total), "B/msg")
	b.ReportMetric(float64(ms1.Mallocs-ms0.Mallocs)/float64(total), "allocs/msg")
	b.ReportMetric(cpuSec*1000, "cpu-ms")
}

// runOptRecv 固定消息量的接收基准：先预热一轮，再统计 b.N 轮
func runOptRecv(b *testing.B, conns, msgs int, payload []byte, mk func(*waiter) (*wskit.Hub, string, func())) {
	b.Helper()
	w := newWaiter(conns * msgs)
	_, url, stop := mk(w)
	var clients []*websocket.Conn
	defer func() {
		stop()
		closeAll(clients)
	}()

	clients = dialN(b, url, conns)
	round := func() time.Duration {
		start := time.Now()
		var wg sync.WaitGroup
		wg.Add(conns)
		for _, c := range clients {
			go func(c *websocket.Conn) {
				defer wg.Done()
				for j := 0; j < msgs; j++ {
					if err := c.WriteMessage(websocket.TextMessage, payload); err != nil {
						return
					}
				}
			}(c)
		}
		wg.Wait()
		w.wait(b, conns*msgs)
		return time.Since(start)
	}

	round() // 预热：稳定 TCP 与协程调度
	runtime.GC()
	var ms0, ms1 runtime.MemStats
	runtime.ReadMemStats(&ms0)
	cpu0 := processCPUSeconds()

	var total int64
	var elapsed time.Duration
	for i := 0; i < b.N; i++ {
		elapsed += round()
		total += int64(conns * msgs)
	}
	cpu1 := processCPUSeconds()
	runtime.ReadMemStats(&ms1)
	reportOpt(b, total, elapsed, cpu1-cpu0, ms0, ms1)
}

// BenchmarkOptRecvRawJSONNoRoute 未注册任何路由时接收 JSON：当前实现跳过信封扫描
func BenchmarkOptRecvRawJSONNoRoute(b *testing.B) {
	runOptRecv(b, recvConns, recvMsgs, optJSONPayload,
		func(w *waiter) (*wskit.Hub, string, func()) {
			return startHub(b, wskit.Config{HandlerQueueSize: bigQueue}, wskit.Hooks{
				OnMessage: func(*wskit.Conn, []byte) { w.hit() },
			})
		})
}

// BenchmarkOptRecvRawText 接收纯文本：覆盖 jobs 队列的字节计数、入出队与加锁路径
func BenchmarkOptRecvRawText(b *testing.B) {
	runOptRecv(b, recvConns, recvMsgs, rawTextPayload,
		func(w *waiter) (*wskit.Hub, string, func()) {
			return startHub(b, wskit.Config{HandlerQueueSize: bigQueue}, wskit.Hooks{
				OnMessage: func(*wskit.Conn, []byte) { w.hit() },
			})
		})
}

// BenchmarkOptSendMultiBurst 一轮内向全部连接连续广播 calls 次，制造每连接 out 队列积压
func BenchmarkOptSendMultiBurst(b *testing.B) {
	const (
		conns = sendConns
		calls = 1000
		total = conns * calls
	)

	var set serverConns
	hub, url, stop := startHub(b, wskit.Config{
		SendQueueSize:    calls * 2,
		HandlerQueueSize: bigQueue,
	}, wskit.Hooks{OnConnect: set.hook})
	var clients []*websocket.Conn
	defer func() {
		stop()
		closeAll(clients)
	}()

	clients = dialN(b, url, conns)
	sconns := set.wait(b, conns, 10*time.Second)
	ids := make([]string, len(sconns))
	for i, c := range sconns {
		ids[i] = c.ConnID()
	}

	w := newWaiter(total)
	startReaders(clients, w)
	msg := wskit.Text("hello")

	round := func() time.Duration {
		start := time.Now()
		for j := 0; j < calls; j++ {
			if err := hub.SendMultiConn(ids, msg); err != nil {
				b.Fatalf("SendMultiConn: %v", err)
			}
		}
		w.wait(b, total)
		return time.Since(start)
	}

	round()
	runtime.GC()
	var ms0, ms1 runtime.MemStats
	runtime.ReadMemStats(&ms0)
	cpu0 := processCPUSeconds()

	var all int64
	var elapsed time.Duration
	for i := 0; i < b.N; i++ {
		elapsed += round()
		all += total
	}
	cpu1 := processCPUSeconds()
	runtime.ReadMemStats(&ms1)
	reportOpt(b, all, elapsed, cpu1-cpu0, ms0, ms1)
}

// BenchmarkOptSendConnConcurrent 单连接多生产者并发 Send，制造 out 队列锁与唤醒竞争
func BenchmarkOptSendConnConcurrent(b *testing.B) {
	const (
		producers   = 8
		perProducer = 1000
		total       = producers * perProducer
	)

	var set serverConns
	_, url, stop := startHub(b, wskit.Config{
		SendQueueSize:    total + 64,
		HandlerQueueSize: bigQueue,
	}, wskit.Hooks{OnConnect: set.hook})
	var clients []*websocket.Conn
	defer func() {
		stop()
		closeAll(clients)
	}()

	clients = dialN(b, url, 1)
	// handler 侧不消费，服务端仅用于统计连接；发送端直接使用 Conn
	sconns := set.wait(b, 1, 10*time.Second)
	c := sconns[0]

	w := newWaiter(total)
	startReaders(clients, w)
	msg := wskit.Text("hello")

	round := func() time.Duration {
		errCh := make(chan error, producers)
		start := time.Now()
		var wg sync.WaitGroup
		wg.Add(producers)
		for p := 0; p < producers; p++ {
			go func() {
				defer wg.Done()
				for j := 0; j < perProducer; j++ {
					if err := c.Send(msg); err != nil {
						errCh <- err
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			b.Fatalf("Send: %v", err)
		}
		w.wait(b, total)
		return time.Since(start)
	}

	round()
	runtime.GC()
	var ms0, ms1 runtime.MemStats
	runtime.ReadMemStats(&ms0)
	cpu0 := processCPUSeconds()

	var all int64
	var elapsed time.Duration
	for i := 0; i < b.N; i++ {
		elapsed += round()
		all += total
	}
	cpu1 := processCPUSeconds()
	runtime.ReadMemStats(&ms1)
	reportOpt(b, all, elapsed, cpu1-cpu0, ms0, ms1)
}
