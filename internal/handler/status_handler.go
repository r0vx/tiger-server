package handler

import (
	"context"
	"log"
	"tiger-server/internal/model"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// HandleGetStatus 获取系统状态
func (h *HTTPHandler) HandleGetStatus(ctx context.Context, c *app.RequestContext) {
	status := h.monitor.GetSystemStatus()
	c.JSON(consts.StatusOK, model.NewSuccessResponse(status))
}

// HandleGetClientStatus 获取客户端状态
func (h *HTTPHandler) HandleGetClientStatus(ctx context.Context, c *app.RequestContext) {
	clientID := c.Param("clientId")
	log.Printf("📊 Getting status for client: %s", clientID)

	client := h.natManager.GetClientByID(clientID)
	if client == nil {
		log.Printf("❌ Client not found in NAT manager: %s", clientID)
		c.JSON(consts.StatusNotFound, model.NewErrorResponse("未找到客户端"))
		return
	}

	status := client.GetStatus()
	log.Printf("📊 Client status: %+v", status)
	c.JSON(consts.StatusOK, model.NewSuccessResponse(status))
}

// HandleGetGroupStatus 获取分组状态
func (h *HTTPHandler) HandleGetGroupStatus(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	clients := h.natManager.GetClientsByGroup(groupID)

	var stats []*model.ClientStatus
	for _, client := range clients {
		stats = append(stats, client.GetStatus())
	}

	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"total":   len(stats),
			"online":  len(stats),
			"clients": stats,
		},
	})
}
