package wskit

import "log/slog"

// Logger 库内使用的日志接口
type ILogger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

// 返回 Hub 的日志接口，如果没有设置则返回默认的日志接口
func (h *Hub) logger() ILogger {
	if h.log != nil {
		return h.log
	}
	return slog.Default()
}
