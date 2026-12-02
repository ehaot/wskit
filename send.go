package wskit

import (
	"context"
	"errors"
)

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
	return h.forwarder.Publish(context.Background(), meta.NodeID, encodeForward(ForwardedPayload{
		Kind:    FwdKindMessage,
		ConnID:  connID,
		MsgType: m.Type,
		Data:    m.Data,
	}))
}

// SendUserClient 向某用户某客户端的所有连接发送消息
//
// 开启多 tab 时该客户端可能同时存在多条连接(每个标签页一条)，全部都会收到
func (h *Hub) SendUserClient(userID, clientType string, m Message) error {
	metas, err := h.registry.LookupByUser(context.Background(), userID)
	if err != nil {
		return err
	}

	var errs []error
	matched := 0
	for _, meta := range metas {
		if meta.ClientType != clientType {
			continue
		}
		matched++
		if err := h.sendMeta(meta, m); err != nil {
			errs = append(errs, err)
		}
	}
	if matched == 0 {
		return ErrConnNotFound
	}
	return errors.Join(errs...)
}

// SendUser 向某用户的所有在线端发送消息(多端同时在线时都会收到)
func (h *Hub) SendUser(userID string, m Message) error {
	metas, err := h.registry.LookupByUser(context.Background(), userID)
	if err != nil {
		return err
	}
	if len(metas) == 0 {
		return ErrConnNotFound
	}

	var errs []error
	for _, meta := range metas {
		if err := h.sendMeta(meta, m); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// SendMultiConn 向多个连接发送消息
func (h *Hub) SendMultiConn(connIDs []string, m Message) error {
	var errs []error
	var remote map[string][]string

	for _, id := range connIDs {
		if c := h.pool.get(id); c != nil {
			if err := c.Send(m); err != nil {
				errs = append(errs, err)
			}
			continue
		}
		meta, ok, err := h.registry.LookupByConnID(context.Background(), id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !ok || meta.NodeID == h.nodeID {
			// 注册表无记录，或注册在本机却不在连接池，刚关闭的竞态，视为已断开
			errs = append(errs, ErrConnNotFound)
			continue
		}
		if remote == nil {
			remote = make(map[string][]string)
		}
		remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
	}

	errs = append(errs, h.forwardByNode(remote, m))
	return errors.Join(errs...)
}

// SendMultiUser 向多个用户的所有在线端发送消息
func (h *Hub) SendMultiUser(userIDs []string, m Message) error {
	var errs []error
	var remote map[string][]string

	for _, uid := range userIDs {
		metas, err := h.registry.LookupByUser(context.Background(), uid)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if len(metas) == 0 {
			errs = append(errs, ErrConnNotFound)
			continue
		}
		for _, meta := range metas {
			if meta.NodeID == h.nodeID {
				if c := h.pool.get(meta.ConnID); c != nil {
					if err := c.Send(m); err != nil {
						errs = append(errs, err)
					}
				} else {
					errs = append(errs, ErrConnNotFound)
				}
				continue
			}
			if remote == nil {
				remote = make(map[string][]string)
			}
			remote[meta.NodeID] = append(remote[meta.NodeID], meta.ConnID)
		}
	}

	errs = append(errs, h.forwardByNode(remote, m))
	return errors.Join(errs...)
}

// SendFilter 向本机满足条件的连接发送消息
func (h *Hub) SendFilter(m Message, pred func(*Conn) bool) error {
	var errs []error
	h.pool.rangeAll(func(c *Conn) bool {
		if pred == nil || pred(c) {
			if err := c.Send(m); err != nil {
				errs = append(errs, err)
			}
		}
		return true
	})
	return errors.Join(errs...)
}

// SendAll 向集群所有连接广播消息
//
// 先向本机所有连接投递，再通过 IForwarder 广播到其它节点
func (h *Hub) SendAll(m Message) error {
	var errs []error

	// 1. 本机广播
	h.pool.rangeAll(func(c *Conn) bool {
		if err := c.Send(m); err != nil {
			errs = append(errs, err)
		}
		return true
	})

	// 单机模式无需编码与跨节点广播，避免无谓的序列化分配
	if _, noop := h.forwarder.(noopForwarder); noop {
		return errors.Join(errs...)
	}

	// 2. 跨节点广播
	payload := encodeForward(ForwardedPayload{
		Kind:    FwdKindMessage,
		All:     true,
		Origin:  h.nodeID,
		MsgType: m.Type,
		Data:    m.Data,
	})
	if err := h.forwarder.Broadcast(context.Background(), payload); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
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
	return h.forwarder.Publish(context.Background(), meta.NodeID, encodeForward(ForwardedPayload{
		Kind:    FwdKindMessage,
		ConnID:  meta.ConnID,
		MsgType: m.Type,
		Data:    m.Data,
	}))
}

// 按节点分组批量转发
func (h *Hub) forwardByNode(remote map[string][]string, m Message) error {
	// forwardBatchSize 限制单次跨节点转发携带的连接数，避免单条 payload 过大
	const forwardBatchSize = 512

	var errs []error
	for nodeID, ids := range remote {
		for start := 0; start < len(ids); start += forwardBatchSize {
			end := min(start+forwardBatchSize, len(ids))
			err := h.forwarder.Publish(context.Background(), nodeID, encodeForward(ForwardedPayload{
				Kind:    FwdKindMessage,
				ConnIDs: ids[start:end],
				MsgType: m.Type,
				Data:    m.Data,
			}))
			if err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// 处理从其它节点转发过来的消息
//
// 收到转发消息后只在本地连接池中投递，不再二次转发
func (h *Hub) handleForwarded(payload []byte) {
	p, err := decodeForward(payload)
	if err != nil {
		h.logger().Error("wskit: failed to decode forwarded payload", "err", err)
		return
	}

	switch p.Kind {
	case FwdKindKick: // 关闭本机上对应的僵尸连接
		if c := h.pool.get(p.ConnID); c != nil {
			h.logger().Info("wskit: kicking zombie connection", "connID", p.ConnID, "reason", p.Reason)
			_ = c.CloseWithCode(CloseCodeReplaced, p.Reason)
		}
	case FwdKindMessage: // 向本地连接投递消息
		m := Message{Type: p.MsgType, Data: p.Data}
		if p.All {
			if p.Origin == h.nodeID {
				return
			}
			// 广播到本机所有连接
			h.pool.rangeAll(func(c *Conn) bool {
				_ = c.Send(m)
				return true
			})
			return
		}

		if p.ConnID != "" { // 单发
			if c := h.pool.get(p.ConnID); c != nil {
				_ = c.Send(m)
			}
		}

		for _, id := range p.ConnIDs { // 批量转发
			if c := h.pool.get(id); c != nil {
				_ = c.Send(m)
			}
		}
	}
}
