package service

import (
	"log"
	"runtime"
	"sync"
	prometheus_metrics "tiger-server/internal/metrics"
	"tiger-server/internal/model"
	"time"
)

var startTime = time.Now() // 程序启动时间

type Monitor struct {
	apiMetrics         sync.Map // map[string]*model.APIMetrics
	resourceMetrics    sync.Map // map[string]*model.ResourceMetrics
	mu                 sync.RWMutex
	metrics            map[string]*model.ResourceMetrics
	cpuUsageHistory    []float64 // CPU使用率历史
	memoryUsageHistory []int64   // 内存使用历史
	qpsHistory         []float64 // QPS历史
}

func NewMonitor() *Monitor {
	return &Monitor{}
}

// RecordAPICall 记录 API 调用
func (m *Monitor) RecordAPICall(apiName string, duration time.Duration, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	value, _ := m.apiMetrics.LoadOrStore(apiName, &model.APIMetrics{
		APIName:     apiName,
		CallCount:   0,
		ErrorCount:  0,
		LastInvoked: time.Now().Unix(),
	})

	metrics := value.(*model.APIMetrics)
	metrics.CallCount++
	metrics.LastInvoked = time.Now().Unix()

	// 添加 Prometheus API 调用总次数
	prometheus_metrics.APICallsTotal.WithLabelValues(apiName).Inc()

	// 添加 Prometheus API 调用延迟
	prometheus_metrics.APILatency.WithLabelValues(apiName).Observe(duration.Seconds())

	if err != nil {
		metrics.ErrorCount++
		// 添加 Prometheus API 错误总次数
		prometheus_metrics.APIErrorsTotal.WithLabelValues(apiName).Inc()
	}

	// 更新延迟统计
	durationSeconds := duration.Seconds()
	if metrics.CallCount == 1 {
		metrics.Latency = durationSeconds
	} else {
		metrics.Latency = (metrics.Latency*float64(metrics.CallCount-1) + durationSeconds) / float64(metrics.CallCount)
	}

	log.Printf("📊 API Call: %s, Count: %d, Latency: %.2fs, Errors: %d",
		apiName, metrics.CallCount, metrics.Latency, metrics.ErrorCount)
}

// RecordResourceUsage 记录资源使用情况
func (m *Monitor) RecordResourceUsage(metrics *model.ResourceMetrics) {
	m.mu.Lock()
	defer m.mu.Unlock()

	clientID := metrics.ClientID

	// 记录历史数据
	if len(m.cpuUsageHistory) >= 60 {
		m.cpuUsageHistory = m.cpuUsageHistory[1:]
	}
	m.cpuUsageHistory = append(m.cpuUsageHistory, metrics.CPUUsage)

	// 计算平均值
	avgCPU := calculateAverage(m.cpuUsageHistory)
	avgQPS := calculateAverage(m.qpsHistory)

	log.Printf("📊 Resource Usage - Client: %s", clientID)
	log.Printf("   CPU: %.2f%% (avg: %.2f%%)", metrics.CPUUsage, avgCPU)
	log.Printf("   Memory: %.2f MB", float64(metrics.MemoryUsage)/1024/1024)
	log.Printf("   Connections: %d", metrics.ConnectionNum)
	log.Printf("   QPS: %.2f (avg: %.2f)", metrics.QPS, avgQPS)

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

// GetResourceMetrics 获取资源使用情况
func (m *Monitor) GetResourceMetrics(clientID string) *model.ResourceMetrics {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if metrics, ok := m.resourceMetrics.Load(clientID); ok {
		return metrics.(*model.ResourceMetrics)
	}
	return nil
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
		Timestamp: time.Now().Unix(),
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
	var totalSeconds float64
	var count int64
	m.apiMetrics.Range(func(_, value interface{}) bool {
		metrics := value.(*model.APIMetrics)
		totalSeconds += metrics.Latency
		count++
		return true
	})
	if count == 0 {
		return 0
	}
	avgSeconds := totalSeconds / float64(count)
	return time.Duration(avgSeconds * float64(time.Second))
}

// GetMemoryUsage 获取内存使用量
func GetMemoryUsage() int64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.Alloc)
}

// calculateAverage 计算平均值
func calculateAverage(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	var sum float64
	for _, value := range values {
		sum += value
	}
	return sum / float64(len(values))
}

// findMax 查找最大值
func findMax(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	max := values[0]
	for _, value := range values {
		if value > max {
			max = value
		}
	}
	return max
}

// GetTotalAPICalls 获取总调用次数
func (m *Monitor) GetTotalAPICalls() int64 {
	var total int64
	m.apiMetrics.Range(func(_, value interface{}) bool {
		metrics := value.(*model.APIMetrics)
		total += metrics.CallCount
		return true
	})
	return total
}
