package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// API 调用总次数
	APICallsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tiger_api_calls_total",
		Help: "API 调用总次数",
	}, []string{"api_name"})

	// API 错误总次数
	APIErrorsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tiger_api_errors_total",
		Help: "API 错误总次数",
	}, []string{"api_name"})

	// API 调用延迟（秒）
	APILatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "tiger_api_latency_seconds",
		Help:    "API 调用延迟（秒）",
		Buckets: prometheus.DefBuckets,
	}, []string{"api_name"})

	// CPU 使用率百分比
	CPUUsage = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tiger_cpu_usage_percent",
		Help: "CPU 使用率百分比",
	}, []string{"client_id"})

	// 内存使用量（字节）
	MemoryUsage = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tiger_memory_usage_bytes",
		Help: "内存使用量（字节）",
	}, []string{"client_id"})

	// 当前连接数
	ConnectionsGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tiger_connections_current",
		Help: "当前连接数",
	}, []string{"client_id"})

	// 当前每秒查询数
	QPSGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tiger_qps_current",
		Help: "当前每秒查询数",
	}, []string{"client_id"})

	// 系统指标
	SystemUptime = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tiger_system_uptime_seconds",
		Help: "系统运行时间（秒）",
	})

	SystemGoroutines = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tiger_system_goroutines_total",
		Help: "当前 goroutine 数量",
	})

	SystemGCPause = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "tiger_system_gc_pause_seconds",
		Help:    "GC 暂停时间（秒）",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5},
	})

	// 连接指标
	ClientOnline = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tiger_client_online_total",
		Help: "在线客户端数量",
	})

	ClientGroups = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "tiger_client_groups_total",
		Help: "分组总数",
	})

	ClientHeartbeat = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tiger_client_heartbeat_delay",
		Help: "客户端心跳延迟（秒）",
	}, []string{"client_id"})

	// 消息指标
	MessageSize = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "tiger_message_size_bytes",
		Help:    "消息大小（字节）",
		Buckets: []float64{64, 256, 1024, 4096, 16384, 65536, 262144},
	}, []string{"type"})

	MessageErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "tiger_message_process_errors",
		Help: "消息处理错误数",
	}, []string{"type"})

	MessageQueueSize = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tiger_message_queue_size",
		Help: "消息队列大小",
	}, []string{"type"})
)
