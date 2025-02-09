package service

import (
	"sync"
)

var (
	callbackPool     *CallbackPool
	callbackPoolOnce sync.Once
)

func SetCallbackPool(pool *CallbackPool) {
	callbackPoolOnce.Do(func() {
		callbackPool = pool
	})
}

func GetCallbackPool() *CallbackPool {
	return callbackPool
}
