package service

import (
	"sync"
	"tiger-server/internal/model"
)

type NatManager struct {
	// 按 clientID 索引连接
	clients sync.Map // map[string]model.Connection
	// 按 groupID 索引客户端列表
	groups sync.Map // map[string]map[string]model.Connection
	// 按 tag 索引客户端列表
	tags sync.Map // map[string]map[string]model.Connection
}

func NewNatManager() *NatManager {
	return &NatManager{}
}

func (m *NatManager) RegisterClient(clientID string, groupID string, tags []string, conn model.Connection) {
	// 保存客户端连接
	m.clients.Store(clientID, conn)

	// 添加到分组
	if groupID != "" {
		if groupInterface, ok := m.groups.Load(groupID); ok {
			if group, ok := groupInterface.(map[string]model.Connection); ok {
				group[clientID] = conn
			} else {
				// 如果类型不匹配，创建新的 map
				clients := make(map[string]model.Connection)
				clients[clientID] = conn
				m.groups.Store(groupID, clients)
			}
		} else {
			clients := make(map[string]model.Connection)
			clients[clientID] = conn
			m.groups.Store(groupID, clients)
		}
	}

	// 添加标签索引
	for _, tag := range tags {
		if tagClientsInterface, ok := m.tags.Load(tag); ok {
			if tagClients, ok := tagClientsInterface.(map[string]model.Connection); ok {
				tagClients[clientID] = conn
			} else {
				// 如果类型不匹配，创建新的 map
				clients := make(map[string]model.Connection)
				clients[clientID] = conn
				m.tags.Store(tag, clients)
			}
		} else {
			clients := make(map[string]model.Connection)
			clients[clientID] = conn
			m.tags.Store(tag, clients)
		}
	}
}

func (m *NatManager) RemoveClient(clientID string) {
	// 清理所有索引中的客户端记录
	if _, ok := m.clients.Load(clientID); ok {
		m.clients.Delete(clientID)
		// 清理分组
		m.groups.Range(func(key, value interface{}) bool {
			if clients, ok := value.(map[string]model.Connection); ok {
				delete(clients, clientID)
			}
			return true
		})
		// 清理标签
		m.tags.Range(func(key, value interface{}) bool {
			if clients, ok := value.(map[string]model.Connection); ok {
				delete(clients, clientID)
			}
			return true
		})
	}
}

// 根据不同条件查找客户端
func (m *NatManager) GetClientByID(clientID string) model.Connection {
	if conn, ok := m.clients.Load(clientID); ok {
		return conn.(model.Connection)
	}
	return nil
}

func (m *NatManager) GetClientsByGroup(groupID string) []model.Connection {
	var result []model.Connection
	if group, ok := m.groups.Load(groupID); ok {
		for _, conn := range group.(map[string]model.Connection) {
			result = append(result, conn)
		}
	}
	return result
}

func (m *NatManager) GetClientsByTag(tag string) []model.Connection {
	var result []model.Connection
	if tagClients, ok := m.tags.Load(tag); ok {
		for _, conn := range tagClients.(map[string]model.Connection) {
			result = append(result, conn)
		}
	}
	return result
}
