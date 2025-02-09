package model

import (
	"tiger-server/pkg/protocol"
)

// Connection 定义了连接接口
type Connection interface {
	GetRemoteIP() string
	GetRemotePort() int
	GetClientID() string
	GetGroupID() string
	GetTags() []string
	GetStatus() *ClientStatus
	SendMessage(*protocol.SekiroMessage) error
	Close() error
	SendInvoke(action string, params interface{}, callback func(interface{})) (interface{}, error)
	Ping() error
}
