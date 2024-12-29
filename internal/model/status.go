package model

import "time"

// ClientStatus 定义客户端状态
type ClientStatus struct {
	ClientID      string `json:"clientId"`
	GroupID       string `json:"groupId"`
	Online        bool   `json:"online"`
	LastHeartbeat int64  `json:"lastHeartbeat"`
	ConnectTime   int64  `json:"connectTime"`
	IP            string `json:"ip"`
	Version       string `json:"version"`
	SystemInfo    struct {
		OS       string  `json:"os"`
		Arch     string  `json:"arch"`
		Memory   int64   `json:"memory"`
		CPUUsage float64 `json:"cpuUsage"`
	} `json:"systemInfo"`
	DisconnectTime int64 `json:"disconnectTime,omitempty"` // 断开连接时间
	LastOnlineTime int64 `json:"lastOnlineTime,omitempty"` // 最后在线时间
}

// StatusManager 定义状态管理接口
type StatusManager interface {
	GetClientStatus(clientID string) (*ClientStatus, error)
	GetGroupStatus(groupID string) ([]*ClientStatus, error)
	UpdateClientStatus(clientID string, status *ClientStatus) error
}

// SystemStatus 系统状态
type SystemStatus struct {
	CPUUsage    float64   `json:"cpuUsage"`
	MemoryUsage int64     `json:"memoryUsage"`
	Uptime      float64   `json:"uptime"`
	Timestamp   time.Time `json:"timestamp"`
}

// NatMapping NAT 映射信息
type NatMapping struct {
	ClientID    string `json:"clientId"`
	PublicIP    string `json:"publicIp"`
	PublicPort  int    `json:"publicPort"`
	PrivateIP   string `json:"privateIp"`
	PrivatePort int    `json:"privatePort"`
}
