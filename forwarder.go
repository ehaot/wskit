package wskit

import (
	"context"
	"encoding/json"
)

const (
	FwdKindMessage = 0 // 转发：投递消息
	FwdKindKick    = 1 // 转发：踢除僵尸连接
)

// 集群模式下消息的转发器接口
type IForwarder interface {
	// Publish 将消息发布到指定节点
	Publish(ctx context.Context, targetNodeID string, payload []byte) error

	// Broadcast 广播消息到所有节点
	Broadcast(ctx context.Context, payload []byte) error

	// Subscribe 订阅本节点的转发消息
	Subscribe(ctx context.Context, nodeID string, handler func(payload []byte)) error

	// Close 关闭转发器，释放订阅资源
	Close() error
}

// noopForwarder 是 [IForwarder] 的空实现，用于单机模式
type noopForwarder struct{}

func (noopForwarder) Publish(context.Context, string, []byte) error         { return nil }
func (noopForwarder) Broadcast(context.Context, []byte) error               { return nil }
func (noopForwarder) Subscribe(context.Context, string, func([]byte)) error { return nil }
func (noopForwarder) Close() error                                          { return nil }

// ForwardedPayload 跨节点转发的消息格式
type ForwardedPayload struct {
	Kind    int      `json:"Kind"`              // FwdKindMessage 或 FwdKindKick
	ConnID  string   `json:"ConnID,omitempty"`  // 目标连接 ID（单发）
	ConnIDs []string `json:"ConnIDs,omitempty"` // 目标连接 ID 列表（批量转发）
	All     bool     `json:"All,omitempty"`     // 广播到所有本地连接
	Origin  string   `json:"Origin,omitempty"`  // 发起广播的节点 ID，接收端据此跳过自身
	MsgType int      `json:"MsgType,omitempty"` // WebSocket 消息类型
	Data    []byte   `json:"Data,omitempty"`    // 消息内容
	Reason  string   `json:"Reason,omitempty"`  // kick 原因
}

func encodeForward(p ForwardedPayload) []byte {
	b, _ := json.Marshal(p)
	return b
}

func decodeForward(b []byte) (ForwardedPayload, error) {
	var p ForwardedPayload
	err := json.Unmarshal(b, &p)
	return p, err
}
