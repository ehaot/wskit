package redisx

import "time"

const (
	defaultPrefix  = "wskit"          // 默认 redis key 前缀
	defaultConnTTL = 90 * time.Second // 默认 TTL 时间
)

type option struct {
	prefix  string
	connTTL time.Duration
}

func newOption(opts []Option) option {
	o := option{prefix: defaultPrefix, connTTL: defaultConnTTL}
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	if o.connTTL < time.Second {
		o.connTTL = time.Second
	}
	return o
}

type Option func(*option)

// WithKeyPrefix 设置 Redis key / channel 的命名前缀，默认 wskit
func WithKeyPrefix(p string) Option {
	return func(o *option) {
		if p != "" {
			o.prefix = p
		}
	}
}

// WithConnTTL 设置连接注册信息的存活时间，默认 90s
//
// 必须大于 Hub 的 [Config.PingPeriod]，否则连接会被误判失效
func WithConnTTL(d time.Duration) Option {
	return func(o *option) {
		if d > 0 {
			o.connTTL = d
		}
	}
}
