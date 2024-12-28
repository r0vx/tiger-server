package main

import (
	"context"
	"log"
	"sync"
	"tiger-server/internal/handler"
	"tiger-server/internal/service"

	"time"

	"github.com/cloudwego/netpoll"
)

func main() {
	// 设置 netpoll 调试日志
	netpoll.SetNumLoops(1) // 使用单个事件循环便于调试
	log.Printf("Starting netpoll server...")

	// 创建连接管理器
	connManager := sync.Map{}
	// 创建 NAT 管理器
	natManager := service.NewNatManager()

	// 创建 EventLoop
	eventLoop, err := netpoll.NewEventLoop(
		func(ctx context.Context, conn netpoll.Connection) error {
			return handler.HandleConnection(ctx, conn, &connManager, natManager)
		},
		netpoll.WithReadTimeout(time.Second*30),
		netpoll.WithIdleTimeout(time.Second*60),
	)
	if err != nil {
		panic(err)
	}

	// 创建 Listener
	listener, err := netpoll.CreateListener("tcp", ":5600")
	if err != nil {
		panic(err)
	}

	log.Printf("🚀 Server starting on :5600")

	// 开始事件循环
	if err := eventLoop.Serve(listener); err != nil {
		panic(err)
	}
}
