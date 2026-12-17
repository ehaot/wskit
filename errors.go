package wskit

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrClosed 表示 Hub 已关闭，不再接受新连接
	ErrClosed = errors.New("hub is closed")
	// ErrConnClosed 表示目标连接已关闭
	ErrConnClosed = errors.New("connection is closed")
	// ErrSendQueueFull 表示连接的发送队列已满，消息被丢弃
	ErrSendQueueFull = errors.New("send queue is full")
	// ErrInvalidMessageType 表示消息类型不是文本帧或二进制帧
	ErrInvalidMessageType = errors.New("invalid message type")
	// ErrConnNotFound 表示连接不存在或已不在连接池中
	ErrConnNotFound = errors.New("connection not found")
	// ErrSlowConsumer 表示连接待处理消息积压超过上限，被服务端作为慢消费者主动关闭
	ErrSlowConsumer = errors.New("slow consumer")
)

const (
	// CloseCodeReplaced 同一用户同一客户端槽位的连接被新连接顶替(多端登录互踢)
	CloseCodeReplaced = 4000
	// CloseCodeRemoved 连接被服务端通过 [Hub.Remove] 主动移除
	CloseCodeRemoved = 4001
	// CloseCodeRouteMismatch 集群注册表中的归属已被其他连接抢占或记录已过期，本连接连续续期未命中达到阈值后被驱逐
	CloseCodeRouteMismatch = 4002
	// CloseCodeSlowConsumer 消息队列积压超过上限，服务端主动断开慢消费者
	CloseCodeSlowConsumer = 4003
)

// errSummary 汇总一次批量操作的失败原因
type errSummary struct {
	closed    int   // ErrConnClosed 次数
	queueFull int   // ErrSendQueueFull 次数
	notFound  int   // ErrConnNotFound 次数
	invalid   int   // ErrInvalidMessageType 次数
	other     int   // 其它错误次数(registry / forwarder 等)
	firstErr  error // 首个非哨兵错误，供 errors.As 解出原始错误
}

// 无失败返回 nil，否则返回聚合错误
func (s errSummary) Err() error {
	if s.closed+s.queueFull+s.notFound+s.invalid+s.other == 0 {
		return nil
	}
	return s
}

// 实现 error interface
func (s errSummary) Error() string {
	var b strings.Builder
	b.WriteString("wskit: batch failed")
	if s.closed > 0 {
		fmt.Fprintf(&b, " closed=%d", s.closed)
	}
	if s.queueFull > 0 {
		fmt.Fprintf(&b, " queueFull=%d", s.queueFull)
	}
	if s.notFound > 0 {
		fmt.Fprintf(&b, " notFound=%d", s.notFound)
	}
	if s.invalid > 0 {
		fmt.Fprintf(&b, " invalid=%d", s.invalid)
	}
	if s.other > 0 {
		fmt.Fprintf(&b, " other=%d", s.other)
	}
	if s.firstErr != nil {
		b.WriteString(": ")
		b.WriteString(s.firstErr.Error())
	}
	return b.String()
}

// 按类别计数匹配哨兵错误，保持 errors.Is 语义
func (s errSummary) Is(target error) bool {
	switch target {
	case ErrConnClosed:
		return s.closed > 0
	case ErrSendQueueFull:
		return s.queueFull > 0
	case ErrConnNotFound:
		return s.notFound > 0
	case ErrInvalidMessageType:
		return s.invalid > 0
	}
	return errors.Is(s.firstErr, target)
}

// 返回首个非哨兵错误
func (s errSummary) Unwrap() error { return s.firstErr }

// 记录一次失败，nil 忽略
func (s *errSummary) add(err error) {
	switch {
	case err == nil:
	case errors.Is(err, ErrConnClosed):
		s.closed++
	case errors.Is(err, ErrSendQueueFull):
		s.queueFull++
	case errors.Is(err, ErrConnNotFound):
		s.notFound++
	case errors.Is(err, ErrInvalidMessageType):
		s.invalid++
	default:
		s.other++
		if s.firstErr == nil {
			s.firstErr = err
		}
	}
}

// opError 为底层错误附加固定操作前缀
type opError struct {
	op  string
	err error
}

func (e *opError) Error() string { return "wskit: " + e.op + ": " + e.err.Error() }
func (e *opError) Unwrap() error { return e.err }
