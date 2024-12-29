package service

import (
	"fmt"
	"sync"
	"tiger-server/internal/model"
	"tiger-server/internal/service/pool"
	"time"
)

type NatManager struct {
	// 按 clientID 索引连接
	pool        *pool.ConnectionPool
	clients     sync.Map // map[string]model.Connection
	groups      sync.Map // map[string]map[string]model.Connection
	tags        sync.Map // map[string]map[string]model.Connection
	natMappings sync.Map // map[string]*model.NatMapping
	monitor     *Monitor
}

func NewNatManager(monitor *Monitor) *NatManager {
	return &NatManager{
		pool: pool.NewConnectionPool(pool.PoolConfig{
			MaxActive:   100,
			MaxIdle:     10,
			IdleTimeout: time.Minute * 5,
			MaxLifetime: time.Hour,
			WaitTimeout: time.Second * 30,
		}),
		monitor: monitor,
	}
}

func (m *NatManager) RegisterClient(clientID string, groupID string, tags []string, conn model.Connection) {
	// 将连接放入连接池
	m.pool.Put(conn)
	// 保存到 clients 映射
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
	conn, err := m.pool.Get(clientID)
	if err != nil {
		return nil
	}
	return conn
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

func (m *NatManager) UpdateNatMapping(clientID string, mapping *model.NatMapping) {
	m.natMappings.Store(clientID, mapping)
}

func (m *NatManager) GetNatMapping(clientID string) *model.NatMapping {
	if mapping, ok := m.natMappings.Load(clientID); ok {
		return mapping.(*model.NatMapping)
	}
	return nil
}

// ForEachClient 遍历所有客户端
func (m *NatManager) ForEachClient(f func(client model.Connection) bool) {
	m.clients.Range(func(key, value interface{}) bool {
		return f(value.(model.Connection))
	})
}

func (m *NatManager) CreateGroup(group *model.Group) error {
	if _, ok := m.groups.Load(group.ID); ok {
		return fmt.Errorf("group already exists: %s", group.ID)
	}
	now := time.Now()
	group.CreateTime = now
	group.UpdateTime = now
	m.groups.Store(group.ID, group)
	return nil
}

func (m *NatManager) DeleteGroup(groupID string) error {
	if _, ok := m.groups.Load(groupID); !ok {
		return fmt.Errorf("group not found: %s", groupID)
	}
	m.groups.Delete(groupID)
	return nil
}

func (m *NatManager) UpdateGroup(group *model.Group) error {
	if _, ok := m.groups.Load(group.ID); !ok {
		return fmt.Errorf("group not found: %s", group.ID)
	}
	group.UpdateTime = time.Now()
	m.groups.Store(group.ID, group)
	return nil
}

func (m *NatManager) GetGroup(groupID string) (*model.Group, error) {
	if value, ok := m.groups.Load(groupID); ok {
		return value.(*model.Group), nil
	}
	return nil, fmt.Errorf("group not found: %s", groupID)
}

func (m *NatManager) GetAllGroups() ([]*model.Group, error) {
	var groups []*model.Group
	m.groups.Range(func(key, value interface{}) bool {
		groups = append(groups, value.(*model.Group))
		return true
	})
	return groups, nil
}

func (m *NatManager) GetClientByGroup(group string) model.Connection {
	if groupInterface, ok := m.groups.Load(group); ok {
		clients := groupInterface.(map[string]model.Connection)
		// 返回第一个在线的客户端
		for _, client := range clients {
			if client.GetStatus() != nil && client.GetStatus().Online {
				return client
			}
		}
	}
	return nil
}

// HandleClientDisconnect 处理客户端断开连接
func (m *NatManager) HandleClientDisconnect(clientID string) {
	// 从连接池中移除
	if client, ok := m.clients.LoadAndDelete(clientID); ok {
		if conn, ok := client.(model.Connection); ok {
			conn.Close()
		}
	}

	// 从分组中移除
	m.groups.Range(func(key, value interface{}) bool {
		if group, ok := value.(map[string]model.Connection); ok {
			delete(group, clientID)
		}
		return true
	})
}
