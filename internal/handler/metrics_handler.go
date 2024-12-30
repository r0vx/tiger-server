package handler

import (
	"context"
	"tiger-server/internal/model"
	"tiger-server/internal/service"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

type MetricsHandler struct {
	collector *service.MetricsCollector
}

func NewMetricsHandler(collector *service.MetricsCollector) *MetricsHandler {
	return &MetricsHandler{collector: collector}
}

// HandleGetMetrics 获取性能指标
func (h *MetricsHandler) HandleGetMetrics(ctx context.Context, c *app.RequestContext) {
	metrics := h.collector.GetMetrics()
	c.JSON(consts.StatusOK, model.NewSuccessResponse(metrics))
}
