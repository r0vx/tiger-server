package handler

import (
	"context"
	"log"
	"tiger-server/internal/model"
	"tiger-server/internal/service"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

type MonitorHandler struct {
	monitor *service.Monitor
}

func NewMonitorHandler(monitor *service.Monitor) *MonitorHandler {
	return &MonitorHandler{monitor: monitor}
}

// HandleGetAPIMetrics 获取 API 指标
func (h *MonitorHandler) HandleGetAPIMetrics(ctx context.Context, c *app.RequestContext) {
	var metrics []*model.APIMetrics

	// 收集所有 API 指标
	h.monitor.ForEachAPIMetrics(func(m *model.APIMetrics) bool {
		metrics = append(metrics, m)
		return true
	})

	// 构造详细响应
	response := map[string]interface{}{
		"metrics": metrics,
		"total":   len(metrics),
		"summary": map[string]interface{}{
			"totalCalls": h.monitor.GetTotalAPICalls(),
			"avgLatency": h.monitor.GetAverageLatency().Seconds(),
			"errorRate":  getErrorRate(metrics),
			"timestamp":  time.Now().Unix(),
		},
	}

	log.Printf("📊 API Metrics: found %d metrics", len(metrics))
	for _, m := range metrics {
		log.Printf("   - %s: calls=%d, errors=%d, latency=%.2fs",
			m.APIName, m.CallCount, m.ErrorCount, m.Latency)
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(response))
}

// 计算错误率
func getErrorRate(metrics []*model.APIMetrics) float64 {
	var totalCalls, totalErrors int64
	for _, m := range metrics {
		totalCalls += m.CallCount
		totalErrors += m.ErrorCount
	}
	if totalCalls == 0 {
		return 0
	}
	return float64(totalErrors) / float64(totalCalls)
}

// HandleGetResourceMetrics 获取资源指标
func (h *MonitorHandler) HandleGetResourceMetrics(ctx context.Context, c *app.RequestContext) {
	// 从路径参数获取 clientId
	clientID := c.Param("clientId")

	log.Printf("📊 Getting resource metrics for client: %s", clientID)

	metrics := h.monitor.GetResourceMetrics(clientID)
	if metrics == nil {
		c.JSON(consts.StatusNotFound, model.NewErrorResponse("未找到资源指标"))
		return
	}

	// 构造响应
	response := map[string]interface{}{
		"metrics": metrics,
		"summary": map[string]interface{}{
			"cpuAvg":    calculateAverage(metrics.CPUUsage),
			"memoryAvg": calculateAverage(float64(metrics.MemoryUsage)),
			"qpsAvg":    calculateAverage(metrics.QPS),
		},
		"timestamp": time.Now().Unix(),
	}

	log.Printf("📊 Resource metrics found: %+v", metrics)

	c.JSON(consts.StatusOK, model.NewSuccessResponse(response))
}

// 计算平均值辅助函数
func calculateAverage(value float64) float64 {
	return value
}

// HandleGetMetrics 获取性能指标
func (h *MonitorHandler) HandleGetMetrics(ctx context.Context, c *app.RequestContext) {
	metrics := h.monitor.GetMetrics()
	c.JSON(consts.StatusOK, model.NewSuccessResponse(metrics))
}
