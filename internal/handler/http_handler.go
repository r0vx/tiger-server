package handler

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"sync/atomic"
	"tiger-server/internal/model"
	"tiger-server/internal/service"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

type HTTPHandler struct {
	natManager *service.NatManager
	monitor    *service.Monitor
	roundRobin uint64 // 添加轮询计数器
}

// 在线设备信息
type ClientInfo struct {
	ClientID string   `json:"clientId"`
	GroupID  string   `json:"groupId"`
	Tags     []string `json:"tags"`
}

func NewHTTPHandler(natManager *service.NatManager, monitor *service.Monitor) *HTTPHandler {
	return &HTTPHandler{
		natManager: natManager,
		monitor:    monitor,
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
	c.JSON(consts.StatusOK, model.NewSuccessResponse(map[string]interface{}{
		"total":   len(clients),
		"clients": clients,
	}))
}

// HandleInvoke 处理调用请求
func (h *HTTPHandler) HandleInvoke(ctx context.Context, c *app.RequestContext) {
	group := string(c.QueryArgs().Peek("group"))
	action := string(c.QueryArgs().Peek("action"))
	clientID := string(c.QueryArgs().Peek("clientId"))

	// 构造参数
	params := make(map[string]string)
	c.QueryArgs().VisitAll(func(key, value []byte) {
		k := string(key)
		decodedValue, err := url.QueryUnescape(string(value))
		if err != nil {
			log.Printf("❌ Failed to decode parameter %s: %v", k, err)
			decodedValue = string(value)
		}
		params[k] = decodedValue
		log.Printf("📝 Parameter: %s = %s", k, decodedValue)
	})

	log.Printf("📦 Full parameters to send: %+v", params)

	var client model.Connection
	if clientID != "" {
		// 如果指定了 clientId，优先使用指定的客户端
		client = h.natManager.GetClientByID(clientID)
		if client == nil {
			c.JSON(consts.StatusNotFound, model.NewErrorResponse("指定的客户端未找到"))
			return
		}
		log.Printf("🎯 Using specified client: %s", clientID)
	} else {
		// 使用轮询方式选择客户端
		client = h.getNextClient(group)
		if client == nil {
			c.JSON(consts.StatusNotFound, model.NewErrorResponse("分组中没有可用设备"))
			return
		}
		log.Printf("🔄 Round-robin selected client from group %s: %s", group, client.GetClientID())
	}

	// 检查客户端状态
	status := client.GetStatus()
	if status == nil || !status.Online {
		c.JSON(consts.StatusServiceUnavailable, model.NewErrorResponse("客户端不在线"))
		return
	}

	// 发送调用请求
	response, err := client.SendInvoke(action, params, nil)
	if err != nil {
		c.JSON(consts.StatusInternalServerError, model.NewErrorResponse(fmt.Sprintf("调用失败: %v", err)))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(response))
}

// getNextClient 使用轮询方式获取下一个客户端
func (h *HTTPHandler) getNextClient(group string) model.Connection {
	clients := h.natManager.GetClientsByGroup(group)
	if len(clients) == 0 {
		log.Printf("❌ No clients found in group: %s", group)
		return nil
	}

	log.Printf("📊 Found %d clients in group %s", len(clients), group)
	for _, client := range clients {
		log.Printf("👤 Client: %s, Status: %+v", client.GetClientID(), client.GetStatus())
	}

	// 使用原子操作增加计数器
	index := atomic.AddUint64(&h.roundRobin, 1) % uint64(len(clients))
	selected := clients[index]

	log.Printf("✅ Selected client %s (index: %d)", selected.GetClientID(), index)
	return selected
}
