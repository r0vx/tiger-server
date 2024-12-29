package model

// CommonResponse 统一的响应格式
type CommonResponse struct {
	OK      bool        `json:"ok"`
	Message string      `json:"message"`
	Status  int         `json:"status"`
	Data    interface{} `json:"data,omitempty"`
}

// NewSuccessResponse 创建成功响应
func NewSuccessResponse(data interface{}) *CommonResponse {
	return &CommonResponse{
		OK:      true,
		Message: "请求成功",
		Status:  0,
		Data:    data,
	}
}

// NewErrorResponse 创建错误响应
func NewErrorResponse(message string) *CommonResponse {
	return &CommonResponse{
		OK:      false,
		Message: message,
		Status:  -1,
	}
}
