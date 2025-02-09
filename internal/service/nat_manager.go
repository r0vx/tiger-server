package service

import (
	"fmt"
	"log"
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
	log.Printf("📝 Registering client: %s, group: %s", clientID, groupID)

	// 将连接放入连接池
	m.pool.Put(conn)
	log.Printf("✅ Added to connection pool: %s", clientID)

	// 保存到 clients 映射
	m.clients.Store(clientID, conn)
	log.Printf("✅ Added to clients map: %s", clientID)

	// 添加到分组
	if groupID != "" {
		log.Printf("📝 Adding client %s to group %s", clientID, groupID)
		if groupInterface, ok := m.groups.Load(groupID); ok {
			if group, ok := groupInterface.(map[string]model.Connection); ok {
				group[clientID] = conn
				log.Printf("✅ Added to existing group map")
			} else {
				// 如果类型不匹配，创建新的 map
				clients := make(map[string]model.Connection)
				clients[clientID] = conn
				m.groups.Store(groupID, clients)
				log.Printf("✅ Created new group map and added client")
			}
		} else {
			clients := make(map[string]model.Connection)
			clients[clientID] = conn
			m.groups.Store(groupID, clients)
			log.Printf("✅ Created new group and added client")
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
	log.Printf("🔍 Looking for client: %s", clientID)

	// 先从 clients map 中查找
	if client, ok := m.clients.Load(clientID); ok {
		log.Printf("✅ Found client in clients map: %s", clientID)
		return client.(model.Connection)
	}

	// 从连接池中获取
	conn, err := m.pool.Get(clientID)
	if err != nil {
		log.Printf("❌ Client not found in pool: %s, error: %v", clientID, err)
		return nil
	}
	log.Printf("✅ Found client in pool: %s", clientID)
	return conn
}

func (m *NatManager) GetClientsByGroup(group string) []model.Connection {
	var result []model.Connection

	if groupInterface, ok := m.groups.Load(group); ok {
		log.Printf("📋 Found group: %s", group)
		if clients, ok := groupInterface.(map[string]model.Connection); ok {
			for clientID, conn := range clients {
				status := conn.GetStatus()
				if status != nil && status.Online {
					log.Printf("✅ Adding online client: %s", clientID)
					result = append(result, conn)
				} else {
					log.Printf("❌ Skipping offline client: %s", clientID)
				}
			}
		}
	} else {
		log.Printf("❌ Group not found: %s", group)
	}

	log.Printf("📊 Total online clients in group %s: %d", group, len(result))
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
	now := time.Now().Unix()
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
	group.UpdateTime = time.Now().Unix()
	m.groups.Store(group.ID, group)
	return nil
}

func (m *NatManager) GetGroup(groupID string) (*model.Group, error) {
	if value, ok := m.groups.Load(groupID); ok {
		if groupMap, ok := value.(map[string]model.Connection); ok {
			// 获取在线客户端列表
			var clients []model.ClientInfo
			for clientID, conn := range groupMap {
				status := conn.GetStatus()
				if status != nil {
					clients = append(clients, model.ClientInfo{
						ClientID:      clientID,
						Online:        status.Online,
						IP:            status.IP,
						LastHeartbeat: status.LastHeartbeat,
						ConnectTime:   status.ConnectTime,
					})
				}
			}

			group := &model.Group{
				ID:          groupID,
				ClientCount: len(groupMap),
				CreateTime:  time.Now().Unix(),
				Clients:     clients, // 添加客户端列表
			}
			return group, nil
		}
		return nil, fmt.Errorf("invalid group data type for group: %s", groupID)
	}
	return nil, fmt.Errorf("group not found: %s", groupID)
}

// GetAllGroups 获取所有分组
func (m *NatManager) GetAllGroups() ([]*model.Group, error) {
	var groups []*model.Group

	m.groups.Range(func(key, value interface{}) bool {
		if groupMap, ok := value.(map[string]model.Connection); ok {
			group := &model.Group{
				ID:          key.(string),
				ClientCount: len(groupMap),
				CreateTime:  time.Now().Unix(),
			}
			groups = append(groups, group)
		}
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
	log.Printf("🔌 Handling client disconnect: %s", clientID)

	// 从 clients map 中移除
	if client, ok := m.clients.LoadAndDelete(clientID); ok {
		log.Printf("✅ Removed from clients map: %s", clientID)
		if conn, ok := client.(model.Connection); ok {
			conn.Close()
		}
	}

	// 从分组中移除
	m.groups.Range(func(key, value interface{}) bool {
		if group, ok := value.(map[string]model.Connection); ok {
			if _, exists := group[clientID]; exists {
				delete(group, clientID)
				log.Printf("✅ Removed from group %s: %s", key, clientID)
			}
		}
		return true
	})

	// 从连接池中移除
	m.pool.Remove(clientID)
	log.Printf("✅ Removed from connection pool: %s", clientID)
}

// CloseAll 关闭所有连接
func (m *NatManager) CloseAll() {
	log.Println("📝 Closing all connections...")

	m.clients.Range(func(key, value interface{}) bool {
		if conn, ok := value.(model.Connection); ok {
			clientID := conn.GetClientID()
			log.Printf("🔌 Closing connection: %s", clientID)
			conn.Close()
		}
		return true
	})
}
