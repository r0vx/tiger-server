package types

// Connection 定义了连接接口
type Connection interface {
	GetRemoteIP() string
	Close() error
}
