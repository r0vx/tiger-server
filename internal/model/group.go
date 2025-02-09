package model

// ClientInfo 客户端信息
type ClientInfo struct {
	ClientID      string `json:"clientId"`
	Online        bool   `json:"online"`
	IP            string `json:"ip"`
	LastHeartbeat int64  `json:"lastHeartbeat"`
	ConnectTime   int64  `json:"connectTime"`
}

// Group 定义分组信息
type Group struct {
	ID          string       `json:"groupId"`
	Name        string       `json:"name,omitempty"`
	ClientCount int          `json:"clientCount"`
	CreateTime  int64        `json:"createTime"`
	UpdateTime  int64        `json:"updateTime,omitempty"`
	Clients     []ClientInfo `json:"clients,omitempty"`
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
