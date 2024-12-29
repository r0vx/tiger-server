package model

// Message 基础消息结构
type Message struct {
	Type    byte   `json:"type"`
	Payload []byte `json:"payload"`
}

// InvokeRequest 调用请求
type InvokeRequest struct {
	Action string      `json:"action"`
	Params interface{} `json:"params"`
}

// InvokeResponse 调用响应
type InvokeResponse struct {
	Status  int         `json:"status"`
	Message string      `json:"message"`
	Data    interface{} `json:"data"`
}

// NatPunchRequest NAT打洞请求
type NatPunchRequest struct {
	TargetID string `json:"targetId"`
}

// NatPunchResponse NAT打洞响应
type NatPunchResponse struct {
	Status     int    `json:"status"`
	Message    string `json:"message"`
	TargetIP   string `json:"targetIp"`
	TargetPort int    `json:"targetPort"`
}
