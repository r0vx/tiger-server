package main

import (
	"context"
	"log"
	"sync"
	"tiger-server/internal/handler"
	"tiger-server/internal/service"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/netpoll"
)

func main() {
	// 创建连接管理器
	connManager := sync.Map{}
	// 创建 NAT 管理器
	natManager := service.NewNatManager()

	// 创建 netpoll 服务器处理长连接
	eventLoop, err := netpoll.NewEventLoop(
		func(ctx context.Context, conn netpoll.Connection) error {
			return handler.HandleConnection(ctx, conn, &connManager, natManager)
		},
	)
	if err != nil {
		panic(err)
	}

	// 创建 Hertz HTTP 服务器
	h := server.Default(
		server.WithHostPorts(":8080"),
	)

	// 创建 HTTP 处理器
	httpHandler := handler.NewHTTPHandler(natManager)

	// 注册 HTTP 路由
	h.GET("/api/clients", httpHandler.HandleGetClients)
	h.GET("/api/invoke", httpHandler.HandleInvoke)

	// 分组管理路由
	h.POST("/api/groups", httpHandler.HandleCreateGroup)
	h.GET("/api/groups", httpHandler.HandleGetGroups)
	h.GET("/api/groups/:groupId", httpHandler.HandleGetGroup)
	h.PUT("/api/groups/:groupId", httpHandler.HandleUpdateGroup)
	h.DELETE("/api/groups/:groupId", httpHandler.HandleDeleteGroup)

	// 状态监控路由
	h.GET("/api/clients/:clientId/status", httpHandler.HandleGetClientStatus)
	h.GET("/api/groups/:groupId/status", httpHandler.HandleGetGroupStatus)

	// 启动 netpoll 服务器
	go func() {
		listener, err := netpoll.CreateListener("tcp", ":5600")
		if err != nil {
			panic(err)
		}
		log.Printf("🚀 TCP server starting on :5600")
		if err := eventLoop.Serve(listener); err != nil {
			panic(err)
		}
	}()

	// 启动 Hertz HTTP 服务器
	log.Printf("🌐 HTTP server starting on :8080")
	h.Spin()
}
