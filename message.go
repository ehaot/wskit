package wskit

import (
	"encoding/json"

	"github.com/gorilla/websocket"
)

// Message 表示一条待发送的 WebSocket 消息
type Message struct {
	Type int    // websocket.TextMessage 或 websocket.BinaryMessage
	Data []byte // 原始消息内容
}

// 判断消息类型是否为业务数据帧(文本帧或二进制帧)
func (m Message) isDataFrame() bool {
	return m.Type == websocket.TextMessage || m.Type == websocket.BinaryMessage
}

// Text 构造一条文本消息
func Text(s string) Message {
	return Message{Type: websocket.TextMessage, Data: []byte(s)}
}

// TextRaw 用字节切片构造一条文本消息
func TextRaw(b []byte) Message {
	return Message{Type: websocket.TextMessage, Data: b}
}

// Binary 构造一条二进制消息
func Binary(b []byte) Message {
	return Message{Type: websocket.BinaryMessage, Data: b}
}

// JSON 将 v 序列化为 JSON 文本消息
func JSON(v any) (Message, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return Message{}, err
	}
	return Message{Type: websocket.TextMessage, Data: b}, nil
}
