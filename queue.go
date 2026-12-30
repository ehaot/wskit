package wskit

import "sync"

const (
	// 队列首次分配容量的默认值，避免空闲队列预分配大块内存
	defaultQueueInitCap = 8
	// 空闲收缩的容量阈值，容量达到该值后长时间空闲时释放队列
	queueShrinkCap = 128
)

// 消息 FIFO 队列，支持有界/无界、按需增长与排空
//
// 存储采用连续切片 + head 下标，首次入队才分配底层切片，之后按 2 倍增长(有界队列不超过 limit)
type queue struct {
	mu       sync.Mutex
	buf      []Message     // 队列元素列表，buf[head:] 为有效元素
	head     int           // 队头下标，表示 buf 中第一个有效元素的索引
	limit    int           // 最大元素数，<= 0 表示无界
	bytes    int64         // 记录队列中待消费消息的累计字节数
	notEmpty chan struct{} // 非空令牌，唤醒等待消费的协程
}

// 初始化队列
//   - limit：最大元素数(<= 0 表示无界)
func (q *queue) init(limit int) {
	if limit > 0 {
		q.limit = limit
	}
}

// 启用消费唤醒能力，仅需要等待消费的队列(如发送队列)调用
func (q *queue) enableNotify() {
	if q.notEmpty == nil {
		q.notEmpty = make(chan struct{}, 1)
	}
}

// 通知消费方队列非空，唤醒等待消费的协程
func (q *queue) wakeNotEmpty() {
	if q.notEmpty == nil {
		return
	}
	select {
	case q.notEmpty <- struct{}{}:
	default:
	}
}

// 返回非空令牌 channel
func (q *queue) ready() <-chan struct{} {
	return q.notEmpty
}

// 尝试按消息条数和累计字节上限入队
//
// 队列条数达到上限返回 ErrQueueFull，累计字节超过上限返回 ErrQueueByteLimit
func (q *queue) tryPush(v Message, byteLimit int64) error {
	size := int64(len(v.Data))
	q.mu.Lock()
	if byteLimit > 0 && q.bytes+size > byteLimit {
		q.mu.Unlock()
		return ErrQueueByteLimit
	}
	ok, wake := q.push(v, 0)
	if !ok {
		q.mu.Unlock()
		return ErrQueueFull
	}
	if byteLimit > 0 {
		q.bytes += size
	}
	q.mu.Unlock()
	if wake {
		q.wakeNotEmpty()
	}
	return nil
}

// 强制入队，忽略上限，仅供 out 队列关闭帧，必须入队的控制消息使用
//
// 不得用于启用字节计数的队列，否则未计入 bytes 的消息出队时会导致字节统计失真
func (q *queue) pushForce(v Message) {
	q.mu.Lock()
	_, _ = q.push(v, 1)
	q.mu.Unlock()
	// 关闭帧需要尽快写出，无条件唤醒
	q.wakeNotEmpty()
}

// 把消息入队，若队列已满则扩容；extra 为允许超出 limit 的临时槽位数
//
// 返回是否入队成功以及是否需要唤醒消费协程
func (q *queue) push(v Message, extra int) (bool, bool) {
	if extra == 0 && q.full() {
		return false, false
	}
	wasEmpty := q.len() == 0
	if q.head > 0 && len(q.buf) == cap(q.buf) {
		// 回收已消费的头部空间，清空尾部残留引用
		n := q.len()
		copy(q.buf, q.buf[q.head:])
		clear(q.buf[n:])
		q.buf = q.buf[:n]
		q.head = 0
	}
	if len(q.buf) == cap(q.buf) {
		q.grow(extra)
	}
	q.buf = append(q.buf, v)
	return true, wasEmpty
}

// 尝试出队，队列为空时返回 false
//
// 取出后会清零对应槽位引用；若队列维护了累计字节数(q.bytes > 0)，按消息长度扣减
func (q *queue) tryPop() (Message, bool) {
	q.mu.Lock()
	if q.head == len(q.buf) { // 表示已消费完队列所有元素，队列为空
		q.mu.Unlock()
		return Message{}, false
	}
	v := q.buf[q.head]
	q.buf[q.head] = Message{}
	q.head++
	if q.bytes > 0 { // 出队即释放该消息占用的字节额度
		q.bytes -= int64(len(v.Data))
	}
	if q.head == len(q.buf) {
		q.buf = q.buf[:0] // 已消费完队列所有元素，清空队列
		q.head = 0
		q.bytes = 0
	}
	q.mu.Unlock()
	return v, true
}

// 按 FIFO 顺序取走队列中的全部元素并重置队列，同时清零槽位引用，空队列返回 nil
func (q *queue) popAll() []Message {
	q.mu.Lock()
	n := q.len()
	if n <= 0 {
		q.buf = q.buf[:0]
		q.head = 0
		q.bytes = 0
		q.mu.Unlock()
		return nil
	}
	out := make([]Message, n)
	copy(out, q.buf[q.head:])
	clear(q.buf)
	q.buf = q.buf[:0]
	q.head = 0
	q.bytes = 0
	q.mu.Unlock()
	return out
}

// 扩容底层切片，按默认初始容量起步、2 倍增长，有界队列不超过 limit+extra
//
// extra 为允许超出 limit 的临时槽位数
func (q *queue) grow(extra int) {
	newCap := defaultQueueInitCap
	if c := cap(q.buf); c > 0 {
		newCap = c * 2
	}
	if q.limit > 0 {
		maxCap := max(q.limit+extra, 1)
		if newCap > maxCap {
			newCap = maxCap
		}
	}
	if newCap <= cap(q.buf) {
		newCap = cap(q.buf) + 1
	}
	buf := make([]Message, len(q.buf), newCap)
	copy(buf, q.buf)
	q.buf = buf
}

// 队列为空时回收底层切片内存占用，返回是否发生收缩
//
// 收缩后不立即重新分配，下次入队时按默认初始容量重新惰性分配
func (q *queue) shrink() bool {
	q.mu.Lock()
	if n := cap(q.buf); n == 0 || n < queueShrinkCap || q.len() != 0 {
		q.mu.Unlock()
		return false
	}
	q.buf = nil
	q.head = 0
	q.bytes = 0
	q.mu.Unlock()
	return true
}

// 返回当前有效元素数量
func (q *queue) len() int {
	return len(q.buf) - q.head
}

// 返回队列当前是否存在待消费元素(并发安全)
func (q *queue) hasItems() bool {
	q.mu.Lock()
	has := q.len() > 0
	q.mu.Unlock()
	return has
}

// 判断队列是否已满
func (q *queue) full() bool {
	return q.limit > 0 && q.len() >= q.limit
}
