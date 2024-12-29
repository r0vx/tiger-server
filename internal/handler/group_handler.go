package handler

import (
	"context"
	"tiger-server/internal/model"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

// HandleCreateGroup 创建分组
func (h *HTTPHandler) HandleCreateGroup(ctx context.Context, c *app.RequestContext) {
	var group model.Group
	if err := c.BindJSON(&group); err != nil {
		c.JSON(consts.StatusBadRequest, map[string]interface{}{
			"status": "error",
			"error":  "Invalid request body",
		})
		return
	}

	if err := h.natManager.CreateGroup(&group); err != nil {
		c.JSON(consts.StatusInternalServerError, map[string]interface{}{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   group,
	})
}

// HandleGetGroups 获取所有分组
func (h *HTTPHandler) HandleGetGroups(ctx context.Context, c *app.RequestContext) {
	groups, err := h.natManager.GetAllGroups()
	if err != nil {
		c.JSON(consts.StatusInternalServerError, map[string]interface{}{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   groups,
	})
}

// HandleGetGroup 获取单个分组
func (h *HTTPHandler) HandleGetGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	group, err := h.natManager.GetGroup(groupID)
	if err != nil {
		c.JSON(consts.StatusNotFound, map[string]interface{}{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   group,
	})
}

// HandleUpdateGroup 更新分组
func (h *HTTPHandler) HandleUpdateGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	var group model.Group
	if err := c.BindJSON(&group); err != nil {
		c.JSON(consts.StatusBadRequest, map[string]interface{}{
			"status": "error",
			"error":  "Invalid request body",
		})
		return
	}
	group.ID = groupID

	if err := h.natManager.UpdateGroup(&group); err != nil {
		c.JSON(consts.StatusInternalServerError, map[string]interface{}{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
		"data":   group,
	})
}

// HandleDeleteGroup 删除分组
func (h *HTTPHandler) HandleDeleteGroup(ctx context.Context, c *app.RequestContext) {
	groupID := c.Param("groupId")
	if err := h.natManager.DeleteGroup(groupID); err != nil {
		c.JSON(consts.StatusInternalServerError, map[string]interface{}{
			"status": "error",
			"error":  err.Error(),
		})
		return
	}

	c.JSON(consts.StatusOK, map[string]interface{}{
		"status": "success",
	})
}
