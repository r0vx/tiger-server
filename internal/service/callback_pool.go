package service

import (
	"sync"
)

// CallbackPool 回调池
type CallbackPool struct {
	pool    sync.Pool
	metrics *MetricsCollector
}

// NewCallbackPool 创建回调池
func NewCallbackPool(metrics *MetricsCollector) *CallbackPool {
	return &CallbackPool{
		pool: sync.Pool{
			New: func() interface{} {
				return make(chan interface{}, 1)
			},
		},
		metrics: metrics,
	}
}

// Get 获取回调通道
func (p *CallbackPool) Get() chan interface{} {
	return p.pool.Get().(chan interface{})
}

// Put 归还回调通道
func (p *CallbackPool) Put(ch chan interface{}) {
	p.pool.Put(ch)
}

// Close 关闭回调池
func (p *CallbackPool) Close() {
	// 清理所有通道
	p.pool.New = nil
}
