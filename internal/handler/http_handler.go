package handler

import (
	"context"
	"log"
	"tiger-server/internal/model"
	"tiger-server/internal/service"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

type HTTPHandler struct {
	natManager *service.NatManager
}

// 在线设备信息
type ClientInfo struct {
	ClientID string   `json:"clientId"`
	GroupID  string   `json:"groupId"`
	Tags     []string `json:"tags"`
}

func NewHTTPHandler(natManager *service.NatManager) *HTTPHandler {
	return &HTTPHandler{
		natManager: natManager,
	}
}

// HandleGetClients 获取在线设备列表
func (h *HTTPHandler) HandleGetClients(ctx context.Context, c *app.RequestContext) {
	// 获取查询参数
	query := c.QueryArgs()
	group := string(query.Peek("group"))

	var clients []ClientInfo

	if group != "" {
		// 获取指定组的客户端
		groupClients := h.natManager.GetClientsByGroup(group)
		for _, client := range groupClients {
			clients = append(clients, ClientInfo{
				ClientID: client.GetClientID(),
				GroupID:  client.GetGroupID(),
				Tags:     client.GetTags(),
			})
		}
	} else {
		// 获取所有客户端
		h.natManager.ForEachClient(func(client model.Connection) bool {
			clients = append(clients, ClientInfo{
				ClientID: client.GetClientID(),
				GroupID:  client.GetGroupID(),
				Tags:     client.GetTags(),
			})
			return true
		})
	}

	// 返回响应
	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"total":   len(clients),
			"clients": clients,
		},
	})
}

func (h *HTTPHandler) HandleInvoke(ctx context.Context, c *app.RequestContext) {
	// 获取查询参数
	query := c.QueryArgs()
	group := string(query.Peek("group"))
	action := string(query.Peek("action"))

	if group == "" || action == "" {
		c.String(consts.StatusBadRequest, "Missing group or action")
		return
	}

	// 收集所有 params 参数
	params := make(map[string]string)
	// 使用 Hertz 的方式获取所有查询参数
	c.QueryArgs().VisitAll(func(key, value []byte) {
		k := string(key)
		if len(k) > 6 && k[:6] == "params" {
			params[k] = string(value)
		}
	})

	// 查找目标客户端
	clients := h.natManager.GetClientsByGroup(group)
	if len(clients) == 0 {
		c.String(consts.StatusNotFound, "No clients found in group")
		return
	}

	// 选择第一个客户端处理请求
	client := clients[0]

	// 发送 INVOKE 消息
	err := client.SendMessage(2, 0, map[string]interface{}{
		"method": action,
		"params": params,
	})

	if err != nil {
		log.Printf("❌ Failed to send invoke message: %v", err)
		c.String(consts.StatusInternalServerError, "Failed to send message")
		return
	}

	// 返回成功响应
	c.JSON(consts.StatusOK, map[string]string{
		"status": "success",
	})
}
