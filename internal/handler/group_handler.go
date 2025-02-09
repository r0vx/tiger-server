package handler

import (
	"context"
	"fmt"
	"log"
	"tiger-server/internal/model"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// HandleCreateGroup 创建分组
func (h *HTTPHandler) HandleCreateGroup(ctx context.Context, c *app.RequestContext) {
	var group model.Group
	if err := c.BindJSON(&group); err != nil {
		c.JSON(consts.StatusOK, model.NewErrorResponse("无效的请求格式"))
		return
	}

	if err := h.natManager.CreateGroup(&group); err != nil {
		c.JSON(consts.StatusOK, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(group))
}

// HandleGetGroups 获取所有分组
func (h *HTTPHandler) HandleGetGroups(ctx context.Context, c *app.RequestContext) {
	groups, err := h.natManager.GetAllGroups()
	if err != nil {
		c.JSON(consts.StatusOK, model.NewErrorResponse(err.Error()))
		return
	}

	response := map[string]interface{}{
		"groups":    groups,
		"total":     len(groups),
		"timestamp": time.Now().Unix(),
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(response))
}

// HandleGetGroup 获取单个分组
func (h *HTTPHandler) HandleGetGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	group, err := h.natManager.GetGroup(groupID)
	if err != nil {
		log.Printf("❌ Get group error: %v", err)
		c.JSON(consts.StatusOK, model.NewErrorResponse(fmt.Sprintf("未找到分组: %s", groupID)))
		return
	}

	response := map[string]interface{}{
		"group": map[string]interface{}{
			"groupId":     group.ID,
			"name":        group.Name,
			"clientCount": group.ClientCount,
			"createTime":  group.CreateTime,
			"updateTime":  group.UpdateTime,
			"clients":     group.Clients,
		},
		"timestamp": time.Now().Unix(),
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(response))
}

// HandleUpdateGroup 更新分组
func (h *HTTPHandler) HandleUpdateGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	var group model.Group
	if err := c.BindJSON(&group); err != nil {
		c.JSON(consts.StatusOK, model.NewErrorResponse("无效的请求格式"))
		return
	}
	group.ID = groupID

	if err := h.natManager.UpdateGroup(&group); err != nil {
		c.JSON(consts.StatusOK, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(group))
}

// HandleDeleteGroup 删除分组
func (h *HTTPHandler) HandleDeleteGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	if err := h.natManager.DeleteGroup(groupID); err != nil {
		c.JSON(consts.StatusOK, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(nil))
}
