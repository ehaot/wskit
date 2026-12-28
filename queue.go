package wskit

import "sync"

const (
	// 队列首次分配容量的默认值，避免空闲队列预分配大块内存
	defaultQueueInitCap = 8
	// 空闲收缩的容量阈值，容量达到该值后长时间空闲时释放队列
	queueShrinkCap = 128
)

// FIFO 队列，支持有界/无界、按需增长与排空
//
// 存储采用连续切片 + head 下标，首次入队才分配底层切片，之后按 2 倍增长(有界队列不超过 limit)
type queue[T any] struct {
	mu       sync.Mutex
	buf      []T           // 队列元素列表，buf[head:] 为有效元素
	head     int           // 队头下标，表示 buf 中第一个有效元素的索引
	limit    int           // 最大元素数，<= 0 表示无界
	initCap  int           // 首次分配容量
	notEmpty chan struct{} // 非空令牌，唤醒等待消费的协程
}

// 初始化队列
//   - limit：最大元素数(<= 0 表示无界)
//   - initCap：首次分配容量(<= 0 使用默认值)
func (q *queue[T]) init(limit, initCap int) {
	q.limit = limit
	if initCap > 0 {
		q.initCap = initCap
	} else {
		q.initCap = defaultQueueInitCap
	}
}

// 启用消费唤醒能力，仅需要等待消费的队列(如发送队列)调用
func (q *queue[T]) enableNotify() {
	if q.notEmpty == nil {
		q.notEmpty = make(chan struct{}, 1)
	}
}

// 通知消费方队列非空，唤醒等待消费的协程
func (q *queue[T]) wakeNotEmpty() {
	if q.notEmpty == nil {
		return
	}
	select {
	case q.notEmpty <- struct{}{}:
	default:
	}
}

// 返回非空令牌 channel
func (q *queue[T]) ready() <-chan struct{} {
	return q.notEmpty
}

// 尝试入队，队列已满时返回 false
func (q *queue[T]) tryPush(v T) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.push(v, 0)
}

// 强制入队，忽略上限，仅供关闭帧等必须入队的控制消息使用
func (q *queue[T]) pushForce(v T) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.push(v, 1)
}

// 把消息入队，若队列已满则扩容；extra 为允许超出 limit 的临时槽位数
func (q *queue[T]) push(v T, extra int) bool {
	if extra == 0 && q.full() {
		return false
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
	if wasEmpty {
		q.wakeNotEmpty()
	}
	return true
}

// 尝试出队，队列为空时返回 false
//
// 取出后会清零对应槽位引用；若仍有剩余元素则补投非空令牌，保证下一轮 select 可继续消费
func (q *queue[T]) tryPop() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	var zero T
	if q.head == len(q.buf) { // 表示已消费完队列所有元素，队列为空
		return zero, false
	}
	v := q.buf[q.head]
	q.buf[q.head] = zero
	q.head++
	if q.head == len(q.buf) {
		q.buf = q.buf[:0] // 已消费完队列所有元素，清空队列
		q.head = 0
	} else {
		q.wakeNotEmpty() // 还有剩余元素，重新投放令牌保证下一轮 select 可继续消费
	}
	return v, true
}

// 按 FIFO 顺序取走队列中的全部元素并重置队列，同时清零槽位引用，空队列返回 nil
func (q *queue[T]) popAll() []T {
	q.mu.Lock()
	defer q.mu.Unlock()

	n := q.len()
	if n <= 0 {
		q.buf = q.buf[:0]
		q.head = 0
		return nil
	}
	out := make([]T, n)
	copy(out, q.buf[q.head:])
	clear(q.buf)
	q.buf = q.buf[:0]
	q.head = 0
	return out
}

// 扩容底层切片，按 initCap 起步、2 倍增长，有界队列不超过 limit+extra
//
// extra 为允许超出 limit 的临时槽位数
func (q *queue[T]) grow(extra int) {
	newCap := q.initCap
	if newCap <= 0 {
		newCap = defaultQueueInitCap
	}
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
	buf := make([]T, len(q.buf), newCap)
	copy(buf, q.buf)
	q.buf = buf
}

// 队列为空时回收底层切片内存占用，返回是否发生收缩
//
// 收缩后不立即重新分配，下次入队时按 initCap 重新惰性分配
func (q *queue[T]) shrink() bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	n := cap(q.buf)
	if q.len() != 0 || n == 0 || n < queueShrinkCap {
		return false
	}
	q.buf = nil
	q.head = 0
	return true
}

// 返回当前有效元素数量
func (q *queue[T]) len() int {
	return len(q.buf) - q.head
}

// 返回队列当前是否存在待消费元素(并发安全)
func (q *queue[T]) hasItems() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.len() > 0
}

// 判断队列是否已满
func (q *queue[T]) full() bool {
	return q.limit > 0 && q.len() >= q.limit
}
