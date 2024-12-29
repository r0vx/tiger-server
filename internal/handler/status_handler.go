package handler

import (
	"context"
	"strings"
	"tiger-server/internal/model"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// HandleGetClientStatus 获取客户端状态
func (h *HTTPHandler) HandleGetClientStatus(ctx context.Context, c *app.RequestContext) {
	clientID := c.Param("clientId")
	// 解析 clientId@groupId 格式
	parts := strings.Split(clientID, "@")
	if len(parts) == 2 {
		clientID = parts[0] // 只使用 clientId 部分
	}

	client := h.natManager.GetClientByID(clientID)
	if client == nil {
		c.JSON(consts.StatusNotFound, map[string]interface{}{
			"status": "error",
			"error":  "Client not found",
		})
		return
	}

	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   client.GetStatus(),
	})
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
