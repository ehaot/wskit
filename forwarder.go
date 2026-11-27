package wskit

import (
	"context"
	"encoding/json"
)

const (
	FwdKindMessage = 0 // 转发：投递消息
	FwdKindKick    = 1 // 转发：踢除僵尸连接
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
