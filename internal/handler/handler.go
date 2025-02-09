package handler

import (
	"context"
	"log"

	"tiger-server/internal/service"

	"github.com/cloudwego/netpoll"
)

// PrepareConnection 在新连接到来时进行准备工作
func PrepareConnection(conn netpoll.Connection) context.Context {
	log.Printf("🔌 Connection attempt from: %s", conn.RemoteAddr().String())

	// 设置连接参数
	conn.AddCloseCallback(func(connection netpoll.Connection) error {
		log.Printf("🔌 Connection closed: %s", connection.RemoteAddr())
		return nil
	})

	return context.Background()
}

// HandleConnection 处理新的连接
func HandleConnection(ctx context.Context, conn netpoll.Connection,
	connManager *service.ConnectionManager,
	natManager *service.NatManager,
	monitor *service.Monitor,
	metrics *service.MetricsCollector) error {

	remoteAddr := conn.RemoteAddr().String()

	// 检查连接是否已存在
	if client, ok := connManager.GetConnection(remoteAddr); ok {
		// 如果连接存在，直接使用已有的连接处理请求
		return client.(*Connection).OnRequest(ctx, conn)
	}

	log.Printf("🌟 New connection handling started: %s", remoteAddr)

	// 创建连接对象
	connection := &Connection{
		conn:       conn,
		remoteIP:   remoteAddr,
		natManager: natManager,
		metrics:    metrics,
		monitor:    monitor,
	}

	// 初始化连接
	connection.init()

	// 保存连接
	connManager.AddConnection(remoteAddr, connection)

	// 设置连接参数
	conn.SetReadTimeout(0) // 禁用读超时
	conn.SetIdleTimeout(0) // 禁用空闲超时
	conn.AddCloseCallback(func(connection netpoll.Connection) error {
		log.Printf("🔌 Connection closed: %s", remoteAddr)
		if client, ok := connManager.GetConnection(remoteAddr); ok {
			if conn, ok := client.(*Connection); ok {
				conn.metrics.RecordConnectionClose()
				conn.Close()
			}
		}
		connManager.RemoveConnection(remoteAddr)
		return nil
	})

	// 设置读事件处理器
	conn.SetOnRequest(connection.OnRequest)
	log.Printf("✅ Connection setup completed: %s", remoteAddr)

	return nil
}
