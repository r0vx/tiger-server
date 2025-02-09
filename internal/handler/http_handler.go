package handler

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"tiger-server/internal/model"
	"tiger-server/internal/service"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

type HTTPHandler struct {
	natManager *service.NatManager
	monitor    *service.Monitor
	roundRobin uint64 // 添加轮询计数器
	requestID  uint64 // 添加请求ID计数器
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

// HandleInvoke 处理调用请求 (支持 GET/POST)
func (h *HTTPHandler) HandleInvoke(ctx context.Context, c *app.RequestContext) {
	startTime := time.Now() // 记录开始时间

	var (
		group    string
		clientID string
		action   string
		params   = make(map[string]string)
	)

	// 根据请求方法获取参数
	switch string(c.Method()) {
	case "GET":
		// GET 参数处理
		group = c.Query("group")
		clientID = c.Query("clientId")
		action = c.Query("action")

		// 获取其他查询参数
		c.QueryArgs().VisitAll(func(key, value []byte) {
			if string(key) != "group" && string(key) != "action" && string(key) != "clientId" {
				params[string(key)] = string(value)
			}
		})

	case "POST":
		// POST 参数处理
		var req struct {
			Group    string            `json:"group"`
			ClientID string            `json:"clientId"`
			Action   string            `json:"action"`
			Params   map[string]string `json:"params"`
		}

		if err := c.BindJSON(&req); err != nil {
			c.JSON(consts.StatusOK, model.NewErrorResponse("invalid request body"))
			return
		}

		group = req.Group
		clientID = req.ClientID
		action = req.Action
		params = req.Params

	default:
		c.JSON(consts.StatusOK, model.NewErrorResponse("method not allowed"))
		return
	}

	// 验证必要参数
	if group == "" || action == "" {
		c.JSON(consts.StatusOK, model.NewErrorResponse("missing required parameters"))
		return
	}

	// 验证客户端和组的关系
	if clientID != "" {
		client := h.natManager.GetClientByID(clientID)
		if client == nil {
			c.JSON(consts.StatusOK, model.NewErrorResponse("client not found"))
			return
		}

		// 验证客户端是否属于指定组
		status := client.GetStatus()
		if status == nil || status.GroupID != group {
			c.JSON(consts.StatusOK, model.NewErrorResponse(fmt.Sprintf(
				"client %s does not belong to group %s", clientID, group)))
			return
		}
	}

	// 获取客户端
	client := h.natManager.GetClientByID(clientID)
	if client == nil {
		c.JSON(consts.StatusOK, model.NewErrorResponse("client not found"))
		return
	}

	// 检查客户端状态
	status := client.GetStatus()
	if status == nil || !status.Online {
		log.Printf("❌ Client is offline: %s, last online: %d", clientID, status.LastOnlineTime)
		c.JSON(consts.StatusOK, model.NewErrorResponse(fmt.Sprintf(
			"client is offline, last online time: %s",
			time.Unix(status.LastOnlineTime, 0).Format(time.RFC3339),
		)))
		return
	}

	// 记录调用信息
	log.Printf("📝 Invoke request - Method: %s, Group: %s, Action: %s, ClientID: %s",
		c.Method(), group, action, clientID)
	log.Printf("📦 Parameters: %+v", params)

	// 发送调用请求
	response, err := client.SendInvoke(action, params, nil)

	// 记录 API 调用指标
	duration := time.Since(startTime)
	h.monitor.RecordAPICall(action, duration, err)

	if err != nil {
		log.Printf("❌ Failed to send invoke: %v", err)
		c.JSON(consts.StatusOK, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, response)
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
