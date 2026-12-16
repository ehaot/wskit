package wskit

import (
	"log/slog"
	"reflect"
)

// 日志记录器接口
type ILogger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

var _ ILogger = (*slog.Logger)(nil)

// SetLogger 设置日志记录器
func (h *Hub) SetLogger(l ILogger) {
	if l == nil {
		return
	}
	if v := reflect.ValueOf(l); v.Kind() == reflect.Pointer && v.IsNil() {
		return
	}
	h.log = l
}

// 得到日志记录器
func (h *Hub) logger() ILogger {
	if h.log != nil {
		return h.log
	}
	return slog.Default()
}
