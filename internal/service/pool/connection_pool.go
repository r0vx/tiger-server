package pool

import (
	"fmt"
	"log"
	"sync"
	"tiger-server/internal/model"
	"time"
)

// ConnectionPool 连接池管理器
type ConnectionPool struct {
	activeConns sync.Map   // 活跃连接池
	idleConns   sync.Map   // 空闲连接池
	config      PoolConfig // 连接池配置
	stats       PoolStats  // 连接统计
	closed      bool       // 添加关闭状态标记
	mu          sync.RWMutex
}

// PoolConfig 连接池配置
type PoolConfig struct {
	MaxActive   int           // 最大活跃连接数
	MaxIdle     int           // 最大空闲连接数
	IdleTimeout time.Duration // 空闲超时时间
	MaxLifetime time.Duration // 连接最大生命周期
	WaitTimeout time.Duration // 等待超时时间
}

// PoolStats 连接池统计
type PoolStats struct {
	ActiveCount   int64 // 当前活跃连接数
	IdleCount     int64 // 当前空闲连接数
	WaitCount     int64 // 等待获取连接的次数
	WaitDuration  int64 // 等待获取连接的总时长
	TimeoutCount  int64 // 获取连接超时的次数
	MaxActiveTime int64 // 最大活跃时间
}

// NewConnectionPool 创建连接池
func NewConnectionPool(config PoolConfig) *ConnectionPool {
	pool := &ConnectionPool{
		config: config,
	}
	go pool.healthCheck()
	return pool
}

// Get 获取连接
func (p *ConnectionPool) Get(clientID string) (model.Connection, error) {
	// 先尝试从空闲池获取
	if conn := p.getIdleConn(clientID); conn != nil {
		return conn, nil
	}

	// 检查活跃连接数是否达到上限
	if p.stats.ActiveCount >= int64(p.config.MaxActive) {
		// 等待可用连接
		return p.waitForConn(clientID)
	}

	// 创建新连接
	return p.createConn(clientID)
}

// Put 归还连接
func (p *ConnectionPool) Put(conn model.Connection) {
	if conn == nil {
		log.Printf("❌ Attempt to put nil connection")
		return
	}

	clientID := conn.GetClientID()
	if clientID == "" {
		log.Printf("❌ Connection has no client ID")
		return
	}

	// 检查连接是否可以重用
	if !p.isConnReusable(conn) {
		log.Printf("♻️ Connection not reusable, closing: %s", clientID)
		conn.Close()
		p.decrementActive()
		return
	}

	// 如果空闲连接达到上限，直接关闭
	if p.stats.IdleCount >= int64(p.config.MaxIdle) {
		log.Printf("♻️ Idle pool full, closing connection: %s", clientID)
		conn.Close()
		p.decrementActive()
		return
	}

	log.Printf("✅ Connection added to idle pool: %s", clientID)
	p.putIdleConn(clientID, conn)
}

// Close 关闭连接池
func (p *ConnectionPool) Close() {
	// p.mu.Lock()
	// defer p.mu.Unlock()

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()

	// 关闭所有空闲连接
	p.idleConns.Range(func(key, value interface{}) bool {
		conns := value.([]model.Connection)
		for _, conn := range conns {
			conn.Close()
		}
		return true
	})

	// 关闭所有活跃连接
	p.activeConns.Range(func(key, value interface{}) bool {
		conn := value.(model.Connection)
		conn.Close()
		return true
	})
}

// getIdleConn 从空闲池获取连接
func (p *ConnectionPool) getIdleConn(clientID string) model.Connection {
	p.mu.Lock()
	defer p.mu.Unlock()

	// 获取客户端的空闲连接列表
	if value, ok := p.idleConns.Load(clientID); ok {
		conns := value.([]model.Connection)
		if len(conns) > 0 {
			// 获取最后一个连接
			conn := conns[len(conns)-1]
			// 更新空闲连接列表
			conns = conns[:len(conns)-1]
			if len(conns) > 0 {
				p.idleConns.Store(clientID, conns)
			} else {
				p.idleConns.Delete(clientID)
			}
			// 更新统计信息
			p.stats.IdleCount--
			p.stats.ActiveCount++
			return conn
		}
	}
	return nil
}

// waitForConn 等待可用连接
func (p *ConnectionPool) waitForConn(clientID string) (model.Connection, error) {
	timeout := time.After(p.config.WaitTimeout)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	p.stats.WaitCount++
	start := time.Now()

	for {
		select {
		case <-timeout:
			p.stats.TimeoutCount++
			return nil, fmt.Errorf("connection pool timeout")
		case <-ticker.C:
			if conn := p.getIdleConn(clientID); conn != nil {
				p.stats.WaitDuration += time.Since(start).Milliseconds()
				return conn, nil
			}
			if p.stats.ActiveCount < int64(p.config.MaxActive) {
				return p.createConn(clientID)
			}
		}
	}
}

// createConn 创建新连接
func (p *ConnectionPool) createConn2(clientID string) (model.Connection, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// 再次检查活跃连接数
	if p.stats.ActiveCount >= int64(p.config.MaxActive) {
		return nil, fmt.Errorf("connection pool is full")
	}

	// TODO: 实际的连接创建逻辑
	// 这里需要实现实际创建连接的逻辑
	// conn := NewConnection(...)

	p.stats.ActiveCount++
	return nil, fmt.Errorf("not implemented")
}

// createConn 创建新连接
func (p *ConnectionPool) createConn(clientID string) (model.Connection, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// 检查活跃连接数
	if p.stats.ActiveCount >= int64(p.config.MaxActive) {
		return nil, fmt.Errorf("connection pool is full")
	}

	// 先从活跃连接池中查找
	if activeConn, ok := p.activeConns.Load(clientID); ok {
		if conn, ok := activeConn.(model.Connection); ok {
			return conn, nil
		}
	}

	// 再从空闲连接池中查找
	if value, ok := p.idleConns.Load(clientID); ok {
		if conns, ok := value.([]model.Connection); ok && len(conns) > 0 {
			conn := conns[len(conns)-1]
			conns = conns[:len(conns)-1]
			if len(conns) > 0 {
				p.idleConns.Store(clientID, conns)
			} else {
				p.idleConns.Delete(clientID)
			}
			p.stats.IdleCount--
			p.stats.ActiveCount++
			p.activeConns.Store(clientID, conn)
			return conn, nil
		}
	}

	// 如果都找不到，返回错误
	return nil, fmt.Errorf("connection not found for client: %s", clientID)
}

// isConnReusable 检查连接是否可以重用
func (p *ConnectionPool) isConnReusable(conn model.Connection) bool {
	if conn == nil {
		return false
	}

	// 获取连接状态
	status := conn.GetStatus()
	if status == nil {
		return false
	}

	// 检查连接是否在线
	if !status.Online {
		return false
	}

	// 检查最后心跳时间
	if time.Now().Unix()-status.LastHeartbeat > int64(p.config.IdleTimeout.Seconds()) {
		log.Printf("❌ Connection heartbeat timeout for client: %s", conn.GetClientID())
		return false
	}

	// 检查连接是否可用
	if err := conn.Ping(); err != nil {
		log.Printf("❌ Connection ping failed for client: %s: %v", conn.GetClientID(), err)
		return false
	}

	return true
}

// putIdleConn 将连接放入空闲池
func (p *ConnectionPool) putIdleConn(clientID string, conn model.Connection) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var conns []model.Connection
	if value, ok := p.idleConns.Load(clientID); ok {
		conns = value.([]model.Connection)
	}
	conns = append(conns, conn)
	p.idleConns.Store(clientID, conns)

	p.stats.IdleCount++
	p.stats.ActiveCount--
}

// decrementActive 减少活跃连接计数
func (p *ConnectionPool) decrementActive() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stats.ActiveCount--
}

// Remove 从连接池中移除连接
func (p *ConnectionPool) Remove(clientID string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// 从活跃连接中移除
	if conn, ok := p.activeConns.LoadAndDelete(clientID); ok {
		if c, ok := conn.(model.Connection); ok {
			c.Close()
		}
		p.stats.ActiveCount--
		log.Printf("✅ Removed active connection: %s", clientID)
	}

	// 从空闲连接中移除
	if conns, ok := p.idleConns.LoadAndDelete(clientID); ok {
		idleConns := conns.([]model.Connection)
		for _, conn := range idleConns {
			conn.Close()
		}
		p.stats.IdleCount -= int64(len(idleConns))
		log.Printf("✅ Removed %d idle connections: %s", len(idleConns), clientID)
	}
}

// 优化健康检查
func (p *ConnectionPool) healthCheck() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		p.mu.RLock()
		if p.closed {
			p.mu.RUnlock()
			return
		}
		p.mu.RUnlock()

		// 使用 map 记录已检查的连接，避免重复检查
		checked := make(map[string]bool)

		// 检查活跃连接
		p.activeConns.Range(func(key, value interface{}) bool {
			clientID := key.(string)
			if checked[clientID] {
				return true
			}

			conn := value.(model.Connection)
			if !p.isConnHealthy(conn) {
				p.Remove(clientID)
			}
			checked[clientID] = true
			return true
		})

		// 检查空闲连接
		p.idleConns.Range(func(key, value interface{}) bool {
			clientID := key.(string)
			if checked[clientID] {
				return true
			}

			conns := value.([]model.Connection)
			var validConns []model.Connection
			for _, conn := range conns {
				if p.isConnHealthy(conn) {
					validConns = append(validConns, conn)
				} else {
					conn.Close()
					p.stats.IdleCount--
				}
			}

			if len(validConns) > 0 {
				p.idleConns.Store(clientID, validConns)
			} else {
				p.idleConns.Delete(clientID)
			}
			checked[clientID] = true
			return true
		})
	}
}

func (p *ConnectionPool) isConnHealthy(conn model.Connection) bool {
	if conn == nil {
		return false
	}

	status := conn.GetStatus()
	if status == nil || !status.Online {
		return false
	}

	// 检查最后心跳时间
	// 修改为
	if time.Now().Unix()-status.LastHeartbeat > int64(p.config.IdleTimeout.Seconds()) {
		return false
	}

	return true
}
