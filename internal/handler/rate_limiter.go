package handler

import (
	"sync"
	"time"
)

type IPRateLimiter struct {
	ips     sync.Map
	window  time.Duration
	maxConn int
}

type connInfo struct {
	count     int
	lastReset time.Time
}

func NewIPRateLimiter(window time.Duration, maxConn int) *IPRateLimiter {
	limiter := &IPRateLimiter{
		window:  window,
		maxConn: maxConn,
	}
	// 启动清理过期记录的goroutine
	go limiter.cleanup()
	return limiter
}

func (l *IPRateLimiter) Allow(ip string) bool {
	now := time.Now()
	info := l.getOrCreate(ip, now)

	// 检查是否需要重置计数
	if now.Sub(info.lastReset) > l.window {
		info.count = 0
		info.lastReset = now
	}

	// 检查连接数
	if info.count >= l.maxConn {
		return false
	}

	info.count++
	return true
}

func (l *IPRateLimiter) getOrCreate(ip string, now time.Time) *connInfo {
	if v, ok := l.ips.Load(ip); ok {
		return v.(*connInfo)
	}
	info := &connInfo{lastReset: now}
	l.ips.Store(ip, info)
	return info
}

func (l *IPRateLimiter) cleanup() {
	ticker := time.NewTicker(l.window)
	defer ticker.Stop()

	for range ticker.C {
		now := time.Now()
		l.ips.Range(func(key, value interface{}) bool {
			info := value.(*connInfo)
			if now.Sub(info.lastReset) > l.window*2 {
				l.ips.Delete(key)
			}
			return true
		})
	}
}
