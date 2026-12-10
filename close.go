package wskit

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

// closeMode 关闭模式
type closeMode uint8

const (
	// 读侧已失败（客户端主动断开、读超时、协议错误、超出读上限等），对端已不可用，不再写关闭帧，直接丢弃 out 并拆除连接
	closeNatural closeMode = iota
	// 业务主动关闭（Conn.Close/CloseWithCode、Hub.Remove、Hub.Close 停机），先等待排空 jobs，再排空 out 后写关闭帧
	closeGraceful
	// 连接被顶替或踢除（本地同槽位顶替、集群 kick），只排空 out，不等待排空 jobs，随后写关闭帧
	closeFlush
	// 保护性立即断开（慢消费者、集群续期未命中驱逐僵尸连接），直接写关闭帧并丢弃 out 中积压消息，不等待排空 jobs
	closeForced
)

// closeInfo 一次关闭的元信息
type closeInfo struct {
	mode    closeMode // 关闭模式
	payload []byte    // 关闭帧 payload，nil 表示不写帧
}

// Remove 主动移除本机上的指定连接
func (h *Hub) Remove(connID string) error {
	c := h.pool.get(connID)
	if c == nil {
		return ErrConnNotFound
	}
	c.CloseWithCode(CloseCodeRemoved, "removed by server")
	return nil
}

// Close 关闭 Hub 并等待所有连接退出
//
// ctx 控制最长等待时间：ctx 结束时返回 ctx.Err()，但连接的清理与转发器关闭仍会在后台继续完成，不会被中断
func (h *Hub) Close(ctx context.Context) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()

	// 关闭全部连接
	h.pool.rangeAll(func(c *Conn) bool {
		c.CloseWithCode(websocket.CloseGoingAway, "server shutting down")
		return true
	})

	done := make(chan struct{})
	go func() {
		h.wg.Wait() // 等待所有连接完成拆除后再关闭转发器，避免写协程向已关闭的转发器续期
		_ = h.forwarder.Close()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 移出连接池、关闭底层连接、关闭通知
func (h *Hub) remove(c *Conn) {
	info := c.closeState.Load()
	if info == nil {
		natural := &closeInfo{mode: closeNatural}
		if c.closeState.CompareAndSwap(nil, natural) {
			info = natural
		} else {
			info = c.closeState.Load()
		}
	}
	h.pool.remove(c)
	// 从集群注册表注销
	if err := h.registry.Unregister(context.Background(), c.connID); err != nil {
		h.logger().Warn("wskit: registry unregister failed", "err", err, "connID", c.connID)
	}

	switch info.mode {
	case closeGraceful:
		h.closeGraceful(c, info)
	case closeFlush:
		// 立即拒绝发送并关闭任务队列
		c.sendClosed.Store(true)
		close(c.jobs)

		select {
		case c.out <- Message{Type: websocket.CloseMessage, Data: info.payload}:
		case <-c.writeDone: // 防止写协程已退出时仍向 out 发送消息造成永久阻塞
		}

		// 等关闭帧真正写出后再释放 socket，避免把关闭帧截断
		<-c.writeDone
		_ = c.ws.Close()
		h.reportAborted(c)

		go func() {
			c.workers.Wait()
			h.invoke(c, "OnClose", h.hooks.OnClose)
			h.wg.Done()
		}()
	default: // closeForced / closeNatural：绕过 out 直接写关闭帧，丢弃队列中剩余消息
		c.sendClosed.Store(true)
		close(c.jobs)

		if info.payload != nil {
			_ = c.ws.WriteControl(websocket.CloseMessage, info.payload, time.Now().Add(h.cfg.WriteDeadline))
		}
		close(c.writeStop)

		// 先关 socket 打断可能卡住的 WriteMessage，再等写协程退出
		_ = c.ws.Close()
		<-c.writeDone
		h.reportAborted(c)

		go func() {
			c.workers.Wait()
			h.invoke(c, "OnClose", h.hooks.OnClose)
			h.wg.Done()
		}()
	}
}

// 优雅关闭：先排空 jobs，再排空 out 并写出关闭帧
func (h *Hub) closeGraceful(c *Conn, info *closeInfo) {
	close(c.jobs)

	workersDone := make(chan struct{})
	go func() { // 新开协程等待 worker 退出，让监听 worker 执行超时能同时运行
		c.workers.Wait()
		close(workersDone)
	}()

	timer := time.NewTimer(h.cfg.CloseTimeout)
	defer timer.Stop()

	select {
	case <-workersDone: // 正常排空，走优雅路径
		c.sendClosed.Store(true)

		select {
		case c.out <- Message{Type: websocket.CloseMessage, Data: info.payload}:
		case <-c.writeDone: // 防止写协程已退出时仍向 out 发送消息造成永久阻塞
		}

		// 等待 writePump 写出关闭帧后退出
		<-c.writeDone

		_ = c.ws.Close()
		h.reportAborted(c)
		h.invoke(c, "OnClose", h.hooks.OnClose)
		h.wg.Done()
	case <-timer.C: // 超时，走强制关闭路径
		h.logger().Warn("wskit: graceful close drain timeout, force close",
			"connID", c.connID, "userID", c.userID, "timeout", h.cfg.CloseTimeout)

		c.sendClosed.Store(true)
		if info.payload != nil {
			deadline := time.Now().Add(min(h.cfg.WriteDeadline, h.cfg.CloseTimeout))
			_ = c.ws.WriteControl(websocket.CloseMessage, info.payload, deadline)
		}
		// 通知 writePump 立即退出，丢弃 out 中剩余消息
		close(c.writeStop)
		_ = c.ws.Close()

		// 等待 writePump 退出
		<-c.writeDone
		h.reportAborted(c)

		go func() { // 新开协程继续等待 worker 退出
			<-workersDone
			h.invoke(c, "OnClose", h.hooks.OnClose)
			h.wg.Done()
		}()
	}
}

// Close 以正常关闭码发起优雅关闭
//
// 该方法只发起关闭流程，不等待关闭完成；连接彻底关闭以 OnClose 回调为准
func (c *Conn) Close() { c.CloseWithCode(websocket.CloseNormalClosure, "") }

// CloseWithCode 以指定关闭码和说明发起优雅关闭
//
// 该方法只发起关闭流程，不等待关闭完成;连接彻底关闭以 OnClose 回调为准
func (c *Conn) CloseWithCode(code int, text string) {
	c.beginClose(closeGraceful, code, text)
}

// beginClose 抢占关闭权并进入指定关闭模式
//
// 返回 false 表示已有其它路径发起关闭，本次未抢占到关闭权
func (c *Conn) beginClose(mode closeMode, code int, text string) bool {
	if c.closeState.Load() != nil {
		return false
	}
	// 关闭帧 payload 上限 125 字节，超长会导致控制帧写出失败，客户端收到 1006 而非预期关闭码
	const maxReason = 123
	if len(text) > maxReason {
		text = text[:maxReason]
		// 截断点可能落在多字节字符中间，向前回退到最近的合法边界
		for len(text) > 0 && !utf8.ValidString(text) {
			text = text[:len(text)-1]
		}
	}
	info := &closeInfo{
		mode:    mode,
		payload: websocket.FormatCloseMessage(code, text),
	}
	if !c.closeState.CompareAndSwap(nil, info) {
		return false
	}
	c.wakeRead()
	return true
}

// 把连接拆除时未写出的出站消息交回业务
func (h *Hub) reportAborted(c *Conn) {
	fn := h.hooks.OnSendAborted
	if fn == nil {
		return
	}
	failed := c.writeFail
	c.writeFail = nil

	var dropped []Message
	if n := len(c.out); n > 0 {
		dropped = make([]Message, 0, n)
	drain:
		for {
			select {
			case m := <-c.out:
				// 只上报业务消息，关闭帧等控制帧不计入
				if m.Type == websocket.TextMessage || m.Type == websocket.BinaryMessage {
					dropped = append(dropped, m)
				}
			default:
				break drain
			}
		}
	}
	if failed == nil && len(dropped) == 0 {
		return
	}
	defer h.recoverHook(c, "OnSendAborted")

	var (
		fm    *Message
		cause error
	)
	if failed != nil {
		fm, cause = &failed.msg, failed.err
	}
	fn(c, fm, dropped, cause)
}
