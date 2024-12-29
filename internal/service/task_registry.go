package service

import (
	"fmt"
	"sync"
	"tiger-server/internal/model"
)

type TaskRegistry struct {
	tasks sync.Map
}

var (
	instance *TaskRegistry
	once     sync.Once
)

// GetInstance 获取单例
func GetInstance() *TaskRegistry {
	once.Do(func() {
		instance = &TaskRegistry{}
	})
	return instance
}

// RegisterTask 注册任务
func (tr *TaskRegistry) RegisterTask(record *model.InvokeRecord) {
	key := fmt.Sprintf("%s-%s-%d", record.ClientID, record.Group, record.SerialNumber)
	tr.tasks.Store(key, record)
}

// RemoveTask 获取并删除任务记录
func (tr *TaskRegistry) RemoveTask(key string) *model.InvokeRecord {
	if value, ok := tr.tasks.LoadAndDelete(key); ok {
		return value.(*model.InvokeRecord)
	}
	return nil
}

// HandleResponse 处理响应
func (tr *TaskRegistry) HandleResponse(clientID string, serialNumber uint64, response interface{}) {
	key := fmt.Sprintf("%s-%d", clientID, serialNumber)
	if value, ok := tr.tasks.Load(key); ok {
		record := value.(*model.InvokeRecord)
		record.ResponseChan <- response
		tr.tasks.Delete(key)
	}
}
