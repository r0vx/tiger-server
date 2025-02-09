package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"tiger-server/internal/config"
	"tiger-server/internal/handler"
	"tiger-server/internal/service"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	hertz "github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/netpoll"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
)

var (
	Version   string
	BuildTime string
	CommitID  string
)

func main() {
	// 设置日志格式
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)

	log.Printf("🚀 Starting puTiger Server %s", Version)
	log.Printf("Build Time: %s", BuildTime)
	log.Printf("Commit ID: %s", CommitID)

	// 加载配置
	cfg, err := config.LoadConfig(".")
	if err != nil {
		log.Fatalf("❌ Failed to load config: %v", err)
	}

	log.Printf("🚀 Config loaded: %v", cfg)

	// 创建监控器和指标收集器
	monitor := service.NewMonitor()
	metrics := service.NewMetricsCollector()

	// 创建 NAT 管理器
	natManager := service.NewNatManager(monitor)

	// 创建回调池并设置全局实例
	callbackPool := service.NewCallbackPool(metrics)
	service.SetCallbackPool(callbackPool)

	// 创建连接管理器
	connManager := service.GetConnectionManager()

	// 优雅关闭
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 处理信号
	go handleSignals(ctx, cancel, natManager, callbackPool)

	// 创建服务器
	server, err := netpoll.NewEventLoop(
		func(ctx context.Context, conn netpoll.Connection) error {
			return handler.HandleConnection(ctx, conn, connManager, natManager, monitor, metrics)
		},
	)
	if err != nil {
		panic(err)
	}

	// 创建 Hertz HTTP 服务器
	h := hertz.Default(
		hertz.WithHostPorts(fmt.Sprintf(":%d", cfg.Server.HTTPPort)),
	)

	// 创建 HTTP 处理器
	httpHandler := handler.NewHTTPHandler(natManager, monitor)

	// 注册 HTTP 路由
	h.GET("/api/clients", httpHandler.HandleGetClients)
	h.GET("/api/invoke", httpHandler.HandleInvoke)
	h.POST("/api/invoke", httpHandler.HandleInvoke)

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

	// 添加 Prometheus 指标路由
	h.GET("/metrics", PrometheusHandler())

	// 启动 netpoll 服务器
	go func() {
		listener, err := netpoll.CreateListener("tcp", fmt.Sprintf(":%d", cfg.Server.TCPPort))
		if err != nil {
			panic(err)
		}
		log.Printf("🚀 TCP server starting on :%d", cfg.Server.TCPPort)
		if err := server.Serve(listener); err != nil {
			panic(err)
		}
	}()

	// 启动 Hertz HTTP 服务器
	log.Printf("🌐 HTTP server starting on :%d", cfg.Server.HTTPPort)
	h.Spin()
}

// PrometheusHandler 处理 metrics 请求
func PrometheusHandler() app.HandlerFunc {
	return func(c context.Context, ctx *app.RequestContext) {
		metrics, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			ctx.String(500, "%s", err)
			return
		}

		ctx.Header("Content-Type", `text/plain; version=0.0.4`)
		for _, mf := range metrics {
			expfmt.MetricFamilyToText(ctx.Response.BodyWriter(), mf)
		}
	}
}

// 添加优雅关闭处理
func handleSignals(ctx context.Context, cancel context.CancelFunc, natManager *service.NatManager, callbackPool *service.CallbackPool) {
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	<-sigChan
	log.Println("🛑 Shutting down gracefully...")

	cancel()

	// 关闭所有连接
	natManager.CloseAll()

	// 等待回调处理完成
	time.Sleep(time.Second)

	log.Println("👋 Goodbye!")
	os.Exit(0)
}
