package handler

import (
	"context"
	"tiger-server/internal/model"
	"tiger-server/internal/service"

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
	apiName := c.Query("api")
	var allMetrics []*model.APIMetrics

	if apiName != "" {
		metrics, err := h.monitor.GetAPIMetrics(apiName)
		if err != nil {
			c.JSON(consts.StatusInternalServerError, model.NewErrorResponse(err.Error()))
			return
		}
		if metrics != nil {
			allMetrics = append(allMetrics, metrics)
		}
	} else {
		// 获取所有 API 指标
		h.monitor.ForEachAPIMetrics(func(metrics *model.APIMetrics) bool {
			allMetrics = append(allMetrics, metrics)
			return true
		})
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(map[string]interface{}{
		"total":   len(allMetrics),
		"metrics": allMetrics,
	}))
}

// HandleGetResourceMetrics 获取资源指标
func (h *MonitorHandler) HandleGetResourceMetrics(ctx context.Context, c *app.RequestContext) {
	clientID := c.Param("clientId")
	metrics, err := h.monitor.GetResourceMetrics(clientID)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(metrics))
}

// HandleGetMetrics 获取性能指标
func (h *MonitorHandler) HandleGetMetrics(ctx context.Context, c *app.RequestContext) {
	metrics := h.monitor.GetMetrics()
	c.JSON(consts.StatusOK, model.NewSuccessResponse(metrics))
}
