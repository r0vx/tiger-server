package main

import (
	"context"
	"log"
	"sync"
	"tiger-server/internal/handler"
	"tiger-server/internal/service"

	hertz "github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/netpoll"
)

var (
	Version   string
	BuildTime string
	CommitID  string
)

func main() {
	log.Printf("🚀 Starting Tiger Server %s", Version)
	log.Printf("Build Time: %s", BuildTime)
	log.Printf("Commit ID: %s", CommitID)
	// 创建监控器
	monitor := service.NewMonitor()

	// 创建 NAT 管理器
	natManager := service.NewNatManager(monitor)

	// 创建指标收集器
	metrics := service.NewMetricsCollector()

	// 创建连接管理器
	var connManager sync.Map

	// 创建服务器
	server, err := netpoll.NewEventLoop(
		func(ctx context.Context, conn netpoll.Connection) error {
			return handler.HandleConnection(ctx, conn, &connManager, natManager, monitor, metrics)
		},
	)
	if err != nil {
		panic(err)
	}

	// 创建 Hertz HTTP 服务器
	h := hertz.Default(
		hertz.WithHostPorts(":8080"),
	)

	// 创建 HTTP 处理器
	httpHandler := handler.NewHTTPHandler(natManager, monitor)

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

	// 创建监控处理器
	monitorHandler := handler.NewMonitorHandler(monitor)

	// 添加监控路由
	h.GET("/api/metrics/api", monitorHandler.HandleGetAPIMetrics)
	h.GET("/api/metrics/resource/:clientId", monitorHandler.HandleGetResourceMetrics)

	// 创建指标处理器
	metricsHandler := handler.NewMetricsHandler(metrics)

	// 添加指标路由
	h.GET("/api/metrics/performance", metricsHandler.HandleGetMetrics)

	// 启动 netpoll 服务器
	go func() {
		listener, err := netpoll.CreateListener("tcp", ":6600")
		if err != nil {
			panic(err)
		}
		log.Printf("🚀 TCP server starting on :6600")
		if err := server.Serve(listener); err != nil {
			panic(err)
		}
	}()

	// 启动 Hertz HTTP 服务器
	log.Printf("🌐 HTTP server starting on :8080")
	h.Spin()
}
