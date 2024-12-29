package model

// Connection 定义了连接的接口
type Connection interface {
	GetClientID() string
	GetGroupID() string
	GetTags() []string
	SendMessage(msgType byte, serialNumber uint64, data interface{}) error
	GetRemoteIP() string
	GetRemotePort() int
	GetStatus() *ClientStatus
}
