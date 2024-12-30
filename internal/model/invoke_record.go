package model

import (
	"fmt"
	"time"
)

// InvokeRecord 表示一个调用任务
type InvokeRecord struct {
	ClientID     string
	Group        string
	SerialNumber uint64
	ParamContent string
	AddTime      int64
	ResponseChan chan interface{}
	Callback     func(interface{}) // 异步回调函数
}

// WaitResponse 等待响应，支持超时
func (r *InvokeRecord) WaitResponse(timeout time.Duration) (interface{}, error) {
	select {
	case response := <-r.ResponseChan:
		return response, nil
	case <-time.After(timeout):
		return nil, fmt.Errorf("timeout waiting for response")
	}
}
