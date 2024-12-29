package service

import (
	"log"
	"runtime"
	"sync"
	"tiger-server/internal/model"
	"time"
)

var startTime = time.Now() // 程序启动时间

type Monitor struct {
	apiMetrics      sync.Map // map[string]*model.APIMetrics
	resourceMetrics sync.Map // map[string]*model.ResourceMetrics
	mu              sync.RWMutex
}

func NewMonitor() *Monitor {
	return &Monitor{}
}

// RecordAPICall 记录 API 调用
func (m *Monitor) RecordAPICall(apiName string, duration time.Duration, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	metrics, _ := m.apiMetrics.LoadOrStore(apiName, &model.APIMetrics{
		APIName: apiName,
	})

	api := metrics.(*model.APIMetrics)
	api.CallCount++
	api.LastInvoked = time.Now()
	api.Latency = (api.Latency + duration) / 2 // 计算平均延迟

	if err != nil {
		api.ErrorCount++
	}

	log.Printf("📊 API Call recorded: %s, duration: %v, error: %v", apiName, duration, err)
}

// RecordResourceUsage 记录资源使用
func (m *Monitor) RecordResourceUsage(metrics *model.ResourceMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()
	log.Printf("📊 Recording resource usage for client %s: %+v", metrics.ClientID, metrics)
	m.resourceMetrics.Store(metrics.ClientID, metrics)
}

// GetAPIMetrics 获取 API 指标
func (m *Monitor) GetAPIMetrics(apiName string) (*model.APIMetrics, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	log.Printf("📊 Getting metrics for API: %s", apiName)
	if metrics, ok := m.apiMetrics.Load(apiName); ok {
		log.Printf("📊 Found metrics: %+v", metrics)
		return metrics.(*model.APIMetrics), nil
	}
	log.Printf("📊 No metrics found for API: %s", apiName)
	return nil, nil
}

// GetResourceMetrics 获取资源指标
func (m *Monitor) GetResourceMetrics(clientID string) (*model.ResourceMetrics, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	log.Printf("📊 Getting resource metrics for client: %s", clientID)
	if metrics, ok := m.resourceMetrics.Load(clientID); ok {
		log.Printf("📊 Found resource metrics: %+v", metrics)
		return metrics.(*model.ResourceMetrics), nil
	}
	log.Printf("📊 No resource metrics found for client: %s", clientID)
	return nil, nil
}

// ForEachAPIMetrics 遍历所有 API 指标
func (m *Monitor) ForEachAPIMetrics(f func(*model.APIMetrics) bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	m.apiMetrics.Range(func(key, value interface{}) bool {
		return f(value.(*model.APIMetrics))
	})
}

// GetMetrics 获取所有监控指标
func (m *Monitor) GetMetrics() *model.PerformanceMetrics {
	return &model.PerformanceMetrics{
		System: model.SystemMetrics{
			CPUUsage:    GetCPUUsage(),
			MemoryUsage: GetMemoryUsage(),
		},
		Business: model.BusinessMetrics{
			TotalConnections:  m.GetTotalConnections(),
			ActiveConnections: m.GetActiveConnections(),
			RequestsPerSecond: m.GetQPS(),
			AverageLatency:    m.GetAverageLatency(),
		},
		Timestamp: time.Now(),
	}
}

// GetSystemStatus 获取系统状态
func (m *Monitor) GetSystemStatus() *model.SystemStatus {
	return &model.SystemStatus{
		CPUUsage:    GetCPUUsage(),
		MemoryUsage: GetMemoryUsage(),
		Uptime:      time.Since(startTime).Seconds(),
		Timestamp:   time.Now(),
	}
}

// GetTotalConnections 获取总连接数
func (m *Monitor) GetTotalConnections() int64 {
	var total int64
	m.resourceMetrics.Range(func(_, _ interface{}) bool {
		total++
		return true
	})
	return total
}

// GetActiveConnections 获取活跃连接数
func (m *Monitor) GetActiveConnections() int64 {
	var active int64
	m.resourceMetrics.Range(func(_, value interface{}) bool {
		metrics := value.(*model.ResourceMetrics)
		if metrics.ConnectionNum > 0 {
			active++
		}
		return true
	})
	return active
}

// GetQPS 获取每秒请求数
func (m *Monitor) GetQPS() float64 {
	var total float64
	m.apiMetrics.Range(func(_, value interface{}) bool {
		metrics := value.(*model.APIMetrics)
		total += float64(metrics.CallCount)
		return true
	})
	return total / 60.0 // 每分钟请求数转换为每秒
}

// GetAverageLatency 获取平均延迟
func (m *Monitor) GetAverageLatency() time.Duration {
	var total time.Duration
	var count int64
	m.apiMetrics.Range(func(_, value interface{}) bool {
		metrics := value.(*model.APIMetrics)
		total += metrics.Latency
		count++
		return true
	})
	if count == 0 {
		return 0
	}
	return total / time.Duration(count)
}

// GetMemoryUsage 获取内存使用量
func GetMemoryUsage() int64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.Alloc)
}
