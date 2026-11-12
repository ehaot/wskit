package wskit

import "log/slog"

// Logger 库内使用的日志接口
type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

// Hub.logger 返回 Hub 的日志接口，如果没有设置则返回默认的日志接口
func (h *Hub) logger() Logger {
	if h.log != nil {
		return h.log
	}
	return slog.Default()
}
