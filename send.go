package wskit

import (
	"context"

	"github.com/gorilla/websocket"
)

// Send 把消息放入发送队列
//
// 队列满时立即返回 [ErrSendQueueFull]，不阻塞调用方
func (c *Conn) Send(m Message) error {
	if m.Type != websocket.TextMessage && m.Type != websocket.BinaryMessage {
		return ErrInvalidMessageType
	}
	if c.sendClosed.Load() {
		return ErrConnClosed
	}
	select {
	// 与拆除存在极窄竞态：若入队正好落在连接关闭清理时排空 out 之后，本条消息会静默丢失
	case c.out <- m:
		return nil
	default:
		return ErrSendQueueFull
	}
}

// SendText 发送文本消息
func (c *Conn) SendText(s string) error { return c.Send(Text(s)) }

// SendTextRaw 以文本帧发送字节切片
func (c *Conn) SendTextRaw(b []byte) error { return c.Send(TextRaw(b)) }

// SendBinary 发送二进制消息
func (c *Conn) SendBinary(b []byte) error { return c.Send(Binary(b)) }

// SendJSON 将 v 序列化为 JSON 后发送
func (c *Conn) SendJSON(v any) error {
	m, err := JSON(v)
	if err != nil {
		return err
	}
	return c.Send(m)
}

// SendConn 向单个连接发送消息
//
// 先查本机连接池，找不到再查 registry 定位目标节点并转发
func (h *Hub) SendConn(connID string, m Message) error {
	// 1. 本机直发
	if c := h.pool.get(connID); c != nil {
		return c.Send(m)
	}

	// 2. 查 registry 定位目标节点
	meta, ok, err := h.registry.LookupByConnID(context.Background(), connID)
	if err != nil {
		return err
	}
	if !ok {
		return ErrConnNotFound
	}
	if meta.NodeID == h.nodeID {
		// 注册在本机但连接池没有——竞态，刚关闭的竞态，视为已断开
		return ErrConnNotFound
	}

	// 3. 转发到目标节点
	return h.forwarder.Publish(context.Background(), meta.NodeID, encodeForward(forwardedPayload{
		Kind:    fwdKindMessage,
		ConnID:  connID,
		MsgType: m.Type,
		Data:    m.Data,
	}))
}

// SendUserClient 向某用户某客户端的所有连接发送消息
//
// 开启多 tab 时该客户端可能同时存在多条连接(每个标签页一条)，全部都会收到
func (h *Hub) SendUserClient(userID, clientType string, m Message) error {
	if _, ok := h.registry.(*localRegistry); ok {
		conns := h.pool.getByUserClient(userID, clientType)
		return h.sendLocalConns(conns, m)
	}

	metas, err := h.registry.LookupByUser(context.Background(), userID)
	if err != nil {
		return err
	}

	var s errSummary
	matched := 0
	for _, meta := range metas {
		if meta.ClientType != clientType {
			continue
		}
		matched++
		s.add(h.sendMeta(meta, m))
	}
	if matched == 0 {
		return ErrConnNotFound
	}
	return s.Err()
}

// SendUser 向某用户的所有在线端发送消息(多端同时在线时都会收到)
func (h *Hub) SendUser(userID string, m Message) error {
	if _, ok := h.registry.(*localRegistry); ok {
		conns := h.pool.getByUser(userID)
		return h.sendLocalConns(conns, m)
	}

	metas, err := h.registry.LookupByUser(context.Background(), userID)
	if err != nil {
		return err
	}
	if len(metas) == 0 {
		return ErrConnNotFound
	}

	var s errSummary
	for _, meta := range metas {
		s.add(h.sendMeta(meta, m))
	}
	return s.Err()
}

// SendMultiConn 向多个连接发送消息
func (h *Hub) SendMultiConn(connIDs []string, m Message) error {
	var s errSummary
	var remote map[string][]string

	for _, id := range connIDs {
		if c := h.pool.get(id); c != nil {
			s.add(c.Send(m))
			continue
		}
		meta, ok, err := h.registry.LookupByConnID(context.Background(), id)
		if err != nil {
			s.add(err)
			continue
		}
		if !ok || meta.NodeID == h.nodeID {
			// 注册表无记录，或注册在本机却不在连接池，刚关闭的竞态，视为已断开
			s.add(ErrConnNotFound)
			continue
		}
		if remote == nil {
			remote = make(map[string][]string)
		}
		remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
	}

	s.add(h.forwardByNode(remote, m))
	return s.Err()
}

// SendMultiUser 向多个用户的所有在线端发送消息
func (h *Hub) SendMultiUser(userIDs []string, m Message) error {
	var s errSummary
	if _, local := h.registry.(*localRegistry); local {
		for _, uid := range userIDs {
			conns := h.pool.getByUser(uid)
			if len(conns) == 0 {
				s.add(ErrConnNotFound)
				continue
			}
			for _, c := range conns {
				s.add(c.Send(m))
			}
		}
		return s.Err()
	}

	var remote map[string][]string
	for _, uid := range userIDs {
		metas, err := h.registry.LookupByUser(context.Background(), uid)
		if err != nil {
			s.add(err)
			continue
		}
		if len(metas) == 0 {
			s.add(ErrConnNotFound)
			continue
		}
		for _, meta := range metas {
			if meta.NodeID == h.nodeID {
				if c := h.pool.get(meta.ConnID); c != nil {
					s.add(c.Send(m))
				} else {
					s.add(ErrConnNotFound)
				}
				continue
			}
			if remote == nil {
				remote = make(map[string][]string)
			}
			remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
		}
	}

	s.add(h.forwardByNode(remote, m))
	return s.Err()
}

// SendFilter 向本机满足条件的连接发送消息
func (h *Hub) SendFilter(m Message, pred func(*Conn) bool) error {
	var s errSummary
	h.pool.rangeAll(func(c *Conn) bool {
		if pred == nil || pred(c) {
			s.add(c.Send(m))
		}
		return true
	})
	return s.Err()
}

// SendAll 向集群所有连接广播消息
//
// 先向本机所有连接投递，再通过 IForwarder 广播到其它节点
func (h *Hub) SendAll(m Message) error {
	var s errSummary

	// 1. 本机广播
	h.pool.rangeAll(func(c *Conn) bool {
		s.add(c.Send(m))
		return true
	})

	// 单机模式无需编码与跨节点广播，避免无谓的序列化分配
	if _, noop := h.forwarder.(noopForwarder); noop {
		return s.Err()
	}

	// 2. 跨节点广播
	payload := encodeForward(forwardedPayload{
		Kind:    fwdKindMessage,
		All:     true,
		Origin:  h.nodeID,
		MsgType: m.Type,
		Data:    m.Data,
	})
	s.add(h.forwarder.Broadcast(context.Background(), payload))

	return s.Err()
}

// 向一条 ConnMeta 对应的连接发送消息：本机直发或跨节点转发
func (h *Hub) sendMeta(meta ConnMeta, m Message) error {
	if meta.NodeID == h.nodeID {
		// 本机连接
		if c := h.pool.get(meta.ConnID); c != nil {
			return c.Send(m)
		}
		return ErrConnNotFound
	}

	// 跨节点转发
	return h.forwarder.Publish(context.Background(), meta.NodeID, encodeForward(forwardedPayload{
		Kind:    fwdKindMessage,
		ConnID:  meta.ConnID,
		MsgType: m.Type,
		Data:    m.Data,
	}))
}

// 向本地连接发送消息
func (h *Hub) sendLocalConns(conns []*Conn, m Message) error {
	if len(conns) == 0 {
		return ErrConnNotFound
	}
	var s errSummary
	for _, c := range conns {
		s.add(c.Send(m))
	}
	return s.Err()
}
