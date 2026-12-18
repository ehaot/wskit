package tests

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wskit "github.com/ehaot/wskit"
	"github.com/gorilla/websocket"
)

// TestFeatureWorkerPoolLostWakeup 验证全局 worker 池在高并发入队下不丢唤醒、不丢消息
func TestFeatureWorkerPoolLostWakeup(t *testing.T) {
	const (
		conns   = 200
		perConn = 2000
		total   = conns * perConn
	)
	hub, url, stop := startHub(t, wskit.Config{
		HandlerQueueSize:   8192,
		HandlerQueueBytes:  -1,
		HandlerConcurrency: 2,
		WorkerCount:        64,
	}, wskit.Hooks{})
	var handled atomic.Int64
	hub.Handle("/bench", func(*wskit.Context) {
		n := handled.Add(1)
		if n%50 == 0 {
			time.Sleep(200 * time.Microsecond)
		}
	})

	var clients []*websocket.Conn
	defer func() { teardown(stop, clients) }()
	d := newDialer()
	for i := 0; i < conns; i++ {
		c, _, err := d.Dial(url, nil)
		if err != nil {
			t.Fatalf("第 %d 条连接失败：%v", i, err)
		}
		clients = append(clients, c)
	}

	payload := []byte(`{"route":"/bench","data":"x"}`)
	var wg sync.WaitGroup
	wg.Add(conns)
	for _, c := range clients {
		go func(c *websocket.Conn) {
			defer wg.Done()
			for i := 0; i < perConn; i++ {
				if err := c.WriteMessage(websocket.TextMessage, payload); err != nil {
					return
				}
			}
		}(c)
	}
	wg.Wait()

	waitCond(t, 20*time.Second, func() bool { return handled.Load() == total })
}

// TestFeatureWorkerPoolConcurrencyLimit 验证单连接并发 handler 数不超过 HandlerConcurrency
func TestFeatureWorkerPoolConcurrencyLimit(t *testing.T) {
	const (
		conc    = 2
		msgs    = 20
		handler = 20 * time.Millisecond
	)
	var active, maxActive atomic.Int32
	done := make(chan struct{}, msgs)
	hub, url, stop := startHub(t, wskit.Config{
		HandlerQueueSize:   64,
		HandlerQueueBytes:  -1,
		HandlerConcurrency: conc,
		WorkerCount:        8,
	}, wskit.Hooks{})
	hub.Handle("/bench", func(*wskit.Context) {
		cur := active.Add(1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(handler)
		active.Add(-1)
		done <- struct{}{}
	})

	clients := []*websocket.Conn{dialWS(t, url)}
	defer teardown(stop, clients)

	payload := []byte(`{"route":"/bench","data":"x"}`)
	for i := 0; i < msgs; i++ {
		if err := clients[0].WriteMessage(websocket.TextMessage, payload); err != nil {
			t.Fatalf("写消息失败：%v", err)
		}
	}

	timeout := time.After(5 * time.Second)
	for i := 0; i < msgs; i++ {
		select {
		case <-done:
		case <-timeout:
			t.Fatalf("等待 handler 完成超时：%d/%d", i, msgs)
		}
	}
	if got := maxActive.Load(); got > conc {
		t.Fatalf("单连接并发 handler 数 %d 超过上限 %d", got, conc)
	} else if got != conc {
		t.Fatalf("单连接并发 handler 数 %d，期望达到上限 %d", got, conc)
	}
}

// TestFeatureWorkerPoolGracefulDrain 验证全局 worker 池下优雅关闭会等待队列消息处理完再触发 OnClose
func TestFeatureWorkerPoolGracefulDrain(t *testing.T) {
	const (
		conns   = 10
		perConn = 100
	)
	var (
		mu       sync.Mutex
		handled  = make(map[string]int)
		closedCh = make(chan string, conns)
	)
	hub, url, stop := startHub(t, wskit.Config{
		HandlerQueueSize:   1024,
		HandlerQueueBytes:  -1,
		HandlerConcurrency: 1,
		WorkerCount:        8,
	}, wskit.Hooks{
		OnClose: func(c *wskit.Conn) {
			closedCh <- c.ConnID()
		},
	})
	hub.Handle("/bench", func(ctx *wskit.Context) {
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		handled[ctx.ConnID()]++
		mu.Unlock()
	})

	var clients []*websocket.Conn
	defer func() { teardown(stop, clients) }()
	for i := 0; i < conns; i++ {
		clients = append(clients, dialWS(t, url))
	}
	waitCond(t, 5*time.Second, func() bool { return hub.Count() == conns })

	payload := []byte(`{"route":"/bench","data":"x"}`)
	var wg sync.WaitGroup
	wg.Add(conns)
	for _, c := range clients {
		go func(c *websocket.Conn) {
			defer wg.Done()
			for i := 0; i < perConn; i++ {
				if err := c.WriteMessage(websocket.TextMessage, payload); err != nil {
					return
				}
			}
		}(c)
	}
	wg.Wait()
	// 等待服务端读循环把已写入的消息读入 jobs 队列
	time.Sleep(100 * time.Millisecond)

	connsSnap := hub.Conns()
	if len(connsSnap) != conns {
		t.Fatalf("连接快照数量异常：%d/%d", len(connsSnap), conns)
	}
	for _, c := range connsSnap {
		if err := hub.Remove(c.ConnID()); err != nil {
			t.Fatalf("移除连接失败：%v", err)
		}
	}

	timeout := time.After(10 * time.Second)
	for i := 0; i < conns; i++ {
		select {
		case id := <-closedCh:
			mu.Lock()
			got := handled[id]
			mu.Unlock()
			if got != perConn {
				t.Fatalf("OnClose 时 handler 仅处理 %d/%d 条消息", got, perConn)
			}
		case <-timeout:
			t.Fatalf("等待 OnClose 超时：%d/%d", i, conns)
		}
	}
}
