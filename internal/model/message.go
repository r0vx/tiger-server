package model

// Message 定义了客户端和服务器之间传递的消息格式
type Message struct {
	Type         byte
	SerialNumber uint64
	URI          string
	Data         []byte
}

// HandshakeRequest 定义了握手请求的结构
type HandshakeRequest struct {
	ClientKey string `json:"clientKey"`
	Timestamp int64  `json:"timestamp"`
}

// HandshakeResponse 定义了握手响应的结构
type HandshakeResponse struct {
	Status    int    `json:"status"`
	Message   string `json:"message"`
	ServerKey string `json:"serverKey"`
}

// NatMapping 定义 NAT 映射信息
type NatMapping struct {
	ClientID    string `json:"clientId"`
	PublicIP    string `json:"publicIp"`
	PublicPort  int    `json:"publicPort"`
	PrivateIP   string `json:"privateIp"`
	PrivatePort int    `json:"privatePort"`
}

// NatPunchRequest NAT 打洞请求
type NatPunchRequest struct {
	ClientID string `json:"clientId"`
	TargetID string `json:"targetId"`
}

// NatPunchResponse NAT 打洞响应
type NatPunchResponse struct {
	Status     int    `json:"status"`
	Message    string `json:"message"`
	TargetIP   string `json:"targetIp"`
	TargetPort int    `json:"targetPort"`
}

type Client struct {
	ClientID string
	GroupID  string   // 用于分组管理
	Tags     []string // 用于标签过滤
}
