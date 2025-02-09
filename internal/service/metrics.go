package service

import (
	"runtime"
	"sync/atomic"
	"tiger-server/internal/model"
	"time"

	"github.com/shirou/gopsutil/cpu"
)

type MetricsCollector struct {
	// 计数器
	totalConnections  int64
	activeConnections int64
	totalRequests     int64
	totalErrors       int64
	totalLatency      int64

	// 采样周期
	sampleInterval time.Duration
	// 最近一次指标
	lastMetrics *model.PerformanceMetrics
}

func NewMetricsCollector() *MetricsCollector {
	collector := &MetricsCollector{
		sampleInterval: time.Second * 5,
	}

	// 启动定期采集
	go collector.collect()

	return collector
}

// 记录连接
func (m *MetricsCollector) RecordConnection(active bool) {
	atomic.AddInt64(&m.totalConnections, 1)
	if active {
		atomic.AddInt64(&m.activeConnections, 1)
	}
}

// 记录连接关闭
func (m *MetricsCollector) RecordConnectionClose() {
	atomic.AddInt64(&m.activeConnections, -1)
}

// 记录请求
func (m *MetricsCollector) RecordRequest(latency time.Duration, err error) {
	if m == nil {
		return
	}
	atomic.AddInt64(&m.totalRequests, 1)
	atomic.AddInt64(&m.totalLatency, int64(latency))
	if err != nil {
		atomic.AddInt64(&m.totalErrors, 1)
	}
}

// 采集指标
func (m *MetricsCollector) collect() {
	ticker := time.NewTicker(m.sampleInterval)
	defer ticker.Stop()

	for range ticker.C {
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)

		totalReqs := atomic.LoadInt64(&m.totalRequests)
		var avgLatency time.Duration
		var qps float64
		var errorRate float64

		if totalReqs > 0 {
			avgLatency = time.Duration(atomic.LoadInt64(&m.totalLatency) / totalReqs)
			qps = float64(totalReqs) / m.sampleInterval.Seconds()
			errorRate = float64(atomic.LoadInt64(&m.totalErrors)) / float64(totalReqs)
		}

		metrics := &model.PerformanceMetrics{
			System: model.SystemMetrics{
				CPUUsage:    GetCPUUsage(),
				MemoryUsage: int64(stats.Alloc),
				Goroutines:  runtime.NumGoroutine(),
				GCPause:     time.Duration(stats.PauseNs[(stats.NumGC+255)%256]),
			},
			Business: model.BusinessMetrics{
				TotalConnections:  atomic.LoadInt64(&m.totalConnections),
				ActiveConnections: atomic.LoadInt64(&m.activeConnections),
				TotalRequests:     totalReqs,
				RequestsPerSecond: qps,
				AverageLatency:    avgLatency,
				ErrorRate:         errorRate,
			},
			Timestamp: time.Now().Unix(),
		}

		m.lastMetrics = metrics
	}
}

// 获取最新指标
func (m *MetricsCollector) GetMetrics() *model.PerformanceMetrics {
	return m.lastMetrics
}

// GetCPUUsage 获取 CPU 使用率
func GetCPUUsage() float64 {
	percentage, err := cpu.Percent(time.Second, false)
	if err != nil {
		return 0
	}
	if len(percentage) > 0 {
		return percentage[0]
	}
	return 0
}

// GetTotalRequests 获取总请求数
func (m *MetricsCollector) GetTotalRequests() int64 {
	return atomic.LoadInt64(&m.totalRequests)
}

// Reset 重置指标
func (m *MetricsCollector) Reset() {
	atomic.StoreInt64(&m.totalConnections, 0)
	atomic.StoreInt64(&m.activeConnections, 0)
	atomic.StoreInt64(&m.totalRequests, 0)
	atomic.StoreInt64(&m.totalErrors, 0)
	atomic.StoreInt64(&m.totalLatency, 0)
}
