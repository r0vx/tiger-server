package model

import "time"

// APIMetrics API 指标
type APIMetrics struct {
	APIName     string  `json:"apiName"`     // API 名称
	CallCount   int64   `json:"callCount"`   // 调用次数
	ErrorCount  int64   `json:"errorCount"`  // 错误次数
	Latency     float64 `json:"latency"`     // 平均延迟（秒）
	LastInvoked int64   `json:"lastInvoked"` // 最后调用时间，改为时间戳
}

// ResourceMetrics 资源使用指标
type ResourceMetrics struct {
	ClientID      string  // 客户端 ID
	CPUUsage      float64 // CPU 使用率
	MemoryUsage   int64   // 内存使用量
	ConnectionNum int     // 连接数
	QPS           float64 // 每秒查询数
}

// MonitorService 监控服务接口
type MonitorService interface {
	// API 调用统计
	RecordAPICall(apiName string, duration time.Duration, err error)

	// 资源使用统计
	RecordResourceUsage(metrics *ResourceMetrics)

	// 获取 API 指标
	GetAPIMetrics(apiName string) (*APIMetrics, error)

	// 获取资源指标
	GetResourceMetrics(clientID string) (*ResourceMetrics, error)
}

// SystemMetrics 系统指标
type SystemMetrics struct {
	CPUUsage    float64       `json:"cpuUsage"`    // CPU 使用率
	MemoryUsage int64         `json:"memoryUsage"` // 内存使用量(bytes)
	Goroutines  int           `json:"goroutines"`  // goroutine 数量
	GCPause     time.Duration `json:"gcPause"`     // GC 暂停时间
}

// BusinessMetrics 业务指标
type BusinessMetrics struct {
	TotalConnections  int64         `json:"totalConnections"`  // 总连接数
	ActiveConnections int64         `json:"activeConnections"` // 活跃连接数
	TotalRequests     int64         `json:"totalRequests"`     // 总请求数
	RequestsPerSecond float64       `json:"requestsPerSecond"` // QPS
	AverageLatency    time.Duration `json:"averageLatency"`    // 平均延迟
	ErrorRate         float64       `json:"errorRate"`         // 错误率
}

// PerformanceMetrics 性能指标
type PerformanceMetrics struct {
	System    SystemMetrics   `json:"system"`    // 系统指标
	Business  BusinessMetrics `json:"business"`  // 业务指标
	Timestamp int64           `json:"timestamp"` // 采集时间，改为时间戳
}
