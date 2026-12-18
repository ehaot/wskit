package wskit

import (
	"context"
	"encoding/json"
	"errors"
)

const (
	fwdKindMessage = 0 // 转发：投递消息
	fwdKindKick    = 1 // 转发：踢除僵尸连接
)

// IForwarder 集群模式下消息的转发器接口
//
// 集群部署下，当目标连接不在本机连接池内时，将消息转发到目标连接所在的节点
type IForwarder interface {
	// Publish 将消息投递到指定节点的私有频道
	Publish(ctx context.Context, targetNodeID string, payload []byte) error

	// Broadcast 广播消息到所有节点，投递到全局频道
	Broadcast(ctx context.Context, payload []byte) error

	// Subscribe 订阅本节点的转发消息，收到消息时调用 handler，此方法应该非阻塞，注册后立即返回
	Subscribe(ctx context.Context, nodeID string, handler func(payload []byte)) error

	// Unsubscribe 取消对指定节点的订阅，释放其占用的资源
	Unsubscribe(ctx context.Context, nodeID string) error

	// Close 关闭转发器，释放订阅资源
	Close() error
}

// noopForwarder 是 [IForwarder] 的空实现，用于单机模式
type noopForwarder struct{}

func (noopForwarder) Publish(context.Context, string, []byte) error         { return nil }
func (noopForwarder) Broadcast(context.Context, []byte) error               { return nil }
func (noopForwarder) Subscribe(context.Context, string, func([]byte)) error { return nil }
func (noopForwarder) Unsubscribe(context.Context, string) error             { return nil }
func (noopForwarder) Close() error                                          { return nil }

// forwardedPayload 跨节点转发的消息格式
type forwardedPayload struct {
	Kind    int      `json:"kind"`              // fwdKindMessage 或 fwdKindKick
	ConnID  string   `json:"connId,omitempty"`  // 目标连接 ID
	ConnIDs []string `json:"connIds,omitempty"` // 目标连接 ID 列表
	All     bool     `json:"all,omitempty"`     // 是否广播到所有本地连接
	Origin  string   `json:"origin,omitempty"`  // 发起广播的节点 ID，接收端据此跳过自身
	MsgType int      `json:"msgType,omitempty"` // WebSocket 消息类型
	Data    []byte   `json:"data,omitempty"`    // 消息内容
	Reason  string   `json:"reason,omitempty"`  // kick 原因
}

func encodeForward(p forwardedPayload) []byte {
	b, _ := json.Marshal(p)
	return b
}

func decodeForward(b []byte) (forwardedPayload, error) {
	var p forwardedPayload
	err := json.Unmarshal(b, &p)
	return p, err
}

// 按节点分组批量转发
func (h *Hub) forwardByNode(remote map[string][]string, m Message) error {
	// 限制单次跨节点转发携带的连接数，避免单条 payload 过大
	const forwardBatchSize = 512

	var errs []error
	for nodeID, ids := range remote {
		for start := 0; start < len(ids); start += forwardBatchSize {
			end := min(start+forwardBatchSize, len(ids))
			err := h.forwarder.Publish(context.Background(), nodeID, encodeForward(forwardedPayload{
				Kind:    fwdKindMessage,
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
		h.reportError(nil, err, "decode forwarded payload failed")
		return
	}

	switch p.Kind {
	case fwdKindKick: // 关闭本机上对应的僵尸连接
		if c := h.pool.get(p.ConnID); c != nil {
			h.logger().Info("wskit: kicking zombie connection", "connID", p.ConnID, "reason", p.Reason)
			c.beginClose(closeFlush, CloseCodeReplaced, p.Reason)
		}
	case fwdKindMessage: // 向本地连接投递消息
		m := Message{Type: p.MsgType, Data: p.Data}
		if !m.isDataFrame() {
			h.reportError(nil, ErrInvalidMessageType, "invalid forwarded message type")
			return
		}

		var s errSummary
		if p.All {
			if p.Origin == h.nodeID {
				return
			}
			// 广播到本机所有连接
			h.pool.rangeAll(func(c *Conn) bool {
				s.add(c.Send(m))
				return true
			})
		} else {
			if p.ConnID != "" { // 单发
				if c := h.pool.get(p.ConnID); c != nil {
					s.add(c.Send(m))
				}
			}

			for _, id := range p.ConnIDs { // 群发
				if c := h.pool.get(id); c != nil {
					s.add(c.Send(m))
				}
			}
		}

		if err := s.Err(); err != nil {
			h.reportError(nil, err, "forwarded message delivery failed")
		}
	}
}

// 判断是否注入非 noop 的转发器
func (h *Hub) hasForwarder() bool {
	_, ok := h.forwarder.(noopForwarder)
	return !ok
}
