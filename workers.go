package wskit

import "sync"

// workerPool 全局 worker 池
type workerPool struct {
	mu     sync.Mutex
	cond   *sync.Cond
	queue  []*Conn
	head   int // 表示当前队列中第一个未处理的连接的索引
	closed bool
	wg     sync.WaitGroup
}

func newWorkerPool(n int) *workerPool {
	p := &workerPool{}
	p.cond = sync.NewCond(&p.mu)
	p.wg.Add(n)
	for range n {
		go p.run()
	}
	return p
}

func (p *workerPool) run() {
	defer p.wg.Done()
	for {
		c, ok := p.pop()
		if !ok {
			return
		}
		c.consumeJobs()
	}
}

func (p *workerPool) push(c *Conn) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.queue = append(p.queue, c)
	p.cond.Signal() // 唤醒一个 worker，消费连接 jobs 队列中消息
	p.mu.Unlock()
}

func (p *workerPool) pop() (*Conn, bool) {
	p.mu.Lock()
	for p.head == len(p.queue) && !p.closed {
		p.cond.Wait()
	}
	if p.head == len(p.queue) {
		p.mu.Unlock()
		return nil, false
	}

	c := p.queue[p.head]
	p.queue[p.head] = nil
	p.head++

	if p.head == len(p.queue) {
		p.queue = p.queue[:0] // 连接已消费完，清空队列
		p.head = 0
	} else if p.head >= 1024 && p.head*2 >= len(p.queue) {
		copy(p.queue, p.queue[p.head:]) // 将未处理的连接移动到队列前端
		n := len(p.queue) - p.head
		clear(p.queue[n:]) // 清空尾部残留的 *Conn 引用
		p.queue = p.queue[:n]
		p.head = 0
	}

	p.mu.Unlock()
	return c, true
}

func (p *workerPool) close() {
	p.mu.Lock()
	p.closed = true
	p.cond.Broadcast() // 唤醒全部 worker，处理剩余的连接 jobs 队列中消息
	p.mu.Unlock()
	p.wg.Wait()
}
