package model

import "time"

// CallbackContext 回调上下文
type CallbackContext struct {
	ClientID     string
	Action       string
	SerialNumber uint64
	StartTime    time.Time
}
