package model

import "time"

// Group 定义分组信息
type Group struct {
	ID          string    `json:"groupId"`
	Description string    `json:"description"`
	CreateTime  time.Time `json:"createTime"`
	UpdateTime  time.Time `json:"updateTime"`
}

// GroupManager 定义分组管理接口
type GroupManager interface {
	CreateGroup(group *Group) error
	DeleteGroup(groupID string) error
	UpdateGroup(group *Group) error
	GetGroup(groupID string) (*Group, error)
	GetAllGroups() ([]*Group, error)
	AddClientToGroup(clientID string, groupID string) error
	RemoveClientFromGroup(clientID string, groupID string) error
	GetClientsInGroup(groupID string) []Connection
}
