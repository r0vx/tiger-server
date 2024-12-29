package model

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
}

// StatusManager 定义状态管理接口
type StatusManager interface {
	GetClientStatus(clientID string) (*ClientStatus, error)
	GetGroupStatus(groupID string) ([]*ClientStatus, error)
	UpdateClientStatus(clientID string, status *ClientStatus) error
}
