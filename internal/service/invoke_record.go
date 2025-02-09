package service

import (
	"context"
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
	Callback     func(interface{})  // 异步回调函数
	ErrorHandler func(error)        // 错误处理函数
	Context      context.Context    // 上下文控制
	Cancel       context.CancelFunc // 取消函数
}

func NewInvokeRecord(clientID, group string, serialNumber uint64, callback func(interface{})) *InvokeRecord {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	return &InvokeRecord{
		ClientID:     clientID,
		Group:        group,
		SerialNumber: serialNumber,
		AddTime:      time.Now().Unix(),
		ResponseChan: GetCallbackPool().Get(), // 从池中获取 channel
		Callback:     callback,
		Context:      ctx,
		Cancel:       cancel,
	}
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

// 优化回调处理
func (r *InvokeRecord) HandleCallback(response interface{}, err error) {
	if err != nil && r.ErrorHandler != nil {
		r.ErrorHandler(err)
		return
	}
	if r.Callback != nil {
		r.Callback(response)
	}
}

func (r *InvokeRecord) Release() {
	if r.Cancel != nil {
		r.Cancel()
	}
	if r.ResponseChan != nil {
		GetCallbackPool().Put(r.ResponseChan)
	}
}
