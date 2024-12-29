package handler

import (
	"context"
	"fmt"
	"tiger-server/internal/model"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// HandleCreateGroup 创建分组
func (h *HTTPHandler) HandleCreateGroup(ctx context.Context, c *app.RequestContext) {
	var group model.Group
	if err := c.BindJSON(&group); err != nil {
		c.JSON(consts.StatusBadRequest, model.NewErrorResponse("无效的请求格式"))
		return
	}

	if err := h.natManager.CreateGroup(&group); err != nil {
		c.JSON(consts.StatusInternalServerError, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(group))
}

// HandleGetGroups 获取所有分组
func (h *HTTPHandler) HandleGetGroups(ctx context.Context, c *app.RequestContext) {
	groups, err := h.natManager.GetAllGroups()
	if err != nil {
		c.JSON(consts.StatusInternalServerError, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(groups))
}

// HandleGetGroup 获取单个分组
func (h *HTTPHandler) HandleGetGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	group, err := h.natManager.GetGroup(groupID)
	if err != nil {
		c.JSON(consts.StatusNotFound, model.NewErrorResponse(fmt.Sprintf("未找到分组: %s", groupID)))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(group))
}

// HandleUpdateGroup 更新分组
func (h *HTTPHandler) HandleUpdateGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	var group model.Group
	if err := c.BindJSON(&group); err != nil {
		c.JSON(consts.StatusBadRequest, model.NewErrorResponse("无效的请求格式"))
		return
	}
	group.ID = groupID

	if err := h.natManager.UpdateGroup(&group); err != nil {
		c.JSON(consts.StatusInternalServerError, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(group))
}

// HandleDeleteGroup 删除分组
func (h *HTTPHandler) HandleDeleteGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	if err := h.natManager.DeleteGroup(groupID); err != nil {
		c.JSON(consts.StatusInternalServerError, model.NewErrorResponse(err.Error()))
		return
	}

	c.JSON(consts.StatusOK, model.NewSuccessResponse(nil))
}
