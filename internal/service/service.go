package service

import (
	"log"
	"sync"
	"tiger-server/internal/types"
	"time"
)

var connectionManager *ConnectionManager

func init() {
	connectionManager = NewConnectionManager()
}

type ConnectionManager struct {
	connections sync.Map
	ipConnCount sync.Map
	mu          sync.Mutex
}

func NewConnectionManager() *ConnectionManager {
	return &ConnectionManager{}
}

func GetConnectionManager() *ConnectionManager {
	return connectionManager
}

func (cm *ConnectionManager) AddConnection(clientKey string, conn interface{}) {
	var remoteIP string
	if c, ok := conn.(types.Connection); ok {
		ip := c.GetRemoteIP()
		remoteIP = ip
	}

	if oldConn, exists := cm.connections.Load(clientKey); exists {
		if closer, ok := oldConn.(interface{ Close() error }); ok {
			log.Printf("🔄 Replacing existing connection for client: %s", clientKey)
			closer.Close()
			time.Sleep(100 * time.Millisecond)
			cm.connections.Delete(clientKey)
			time.Sleep(100 * time.Millisecond)
		}
	}

	cm.connections.Store(clientKey, conn)
	log.Printf("🔵 Connection established for client: %s, ip: %s", clientKey, remoteIP)
}

func (cm *ConnectionManager) GetConnection(clientKey string) (interface{}, bool) {
	return cm.connections.Load(clientKey)
}

func (cm *ConnectionManager) RemoveConnection(clientKey string) {
	cm.connections.Delete(clientKey)
}

func (cm *ConnectionManager) ForEach(f func(key string, value interface{}) bool) {
	cm.connections.Range(func(key, value interface{}) bool {
		return f(key.(string), value)
	})
}
