package retry

import (
	"time"
)

// RetryConfig 重试配置
type RetryConfig struct {
	MaxRetries      int           // 最大重试次数
	InitialInterval time.Duration // 初始重试间隔
	MaxInterval     time.Duration // 最大重试间隔
	Multiplier      float64       // 间隔增长因子
}

// DefaultConfig 默认配置
var DefaultConfig = &RetryConfig{
	MaxRetries:      3,
	InitialInterval: time.Second,
	MaxInterval:     time.Second * 10,
	Multiplier:      2.0,
}

// Backoff 计算重试间隔
func (c *RetryConfig) Backoff(retries int) time.Duration {
	interval := float64(c.InitialInterval)
	for i := 0; i < retries; i++ {
		interval *= c.Multiplier
	}
	if interval > float64(c.MaxInterval) {
		interval = float64(c.MaxInterval)
	}
	return time.Duration(interval)
}
