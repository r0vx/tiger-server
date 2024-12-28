package handler

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"sync"

	"tiger-server/internal/service"

	"github.com/bytedance/sonic"
	"github.com/cloudwego/netpoll"
)

type Connection struct {
	conn       netpoll.Connection
	remoteIP   string
	mu         sync.RWMutex
	clientID   string
	groupID    string
	tags       []string
	handshaked bool
	natManager *service.NatManager
}

// OnRequest 处理读事件
func (c *Connection) OnRequest(ctx context.Context, conn netpoll.Connection) error {
	available := conn.Reader().Len()
	log.Printf("🔍 OnRequest triggered for %s, available bytes: %d, handshaked: %v",
		c.remoteIP, available, c.handshaked)

	defer func() {
		if r := recover(); r != nil {
			log.Printf("❌ Panic in OnRequest: %v", r)
			conn.Close()
		}
	}()

	reader := conn.Reader()
	defer reader.Release()

	// 读取总长度
	lenData, err := reader.Next(4)
	if err != nil {
		return err
	}
	bodyLength := binary.BigEndian.Uint32(lenData)
	if bodyLength > 1024*1024 {
		log.Printf("❌ Message too large: %d", bodyLength)
		return fmt.Errorf("message too large")
	}
	log.Printf("📦 Message length: %d", bodyLength)

	// 检查是否有完整的消息
	if reader.Len() < int(bodyLength) {
		log.Printf("⏳ Waiting for complete message: %d/%d", reader.Len(), bodyLength)
		return nil // 等待更多数据
	}

	// 读取消息类型 (1字节)
	typeData, err := reader.Next(1)
	if err != nil {
		return err
	}
	msgType := typeData[0]

	// 读取序列号 (8字节)
	serialData, err := reader.Next(8)
	if err != nil {
		return err
	}
	serialNumber := binary.BigEndian.Uint64(serialData)

	// 读取URI长度 (1字节)
	uriLenData, err := reader.Next(1)
	if err != nil {
		return err
	}
	uriLen := int(uriLenData[0])

	// 读取URI
	uriData, err := reader.Next(uriLen)
	if err != nil {
		return err
	}
	uri := string(uriData)

	// 读取剩余数据
	dataLen := int(bodyLength) - 10 - uriLen
	data, err := reader.Next(dataLen)
	if err != nil {
		return err
	}

	log.Printf("📨 Message: type=%d, serial=%d, uri=%s, dataLen=%d",
		msgType, serialNumber, uri, len(data))

	// 处理消息
	return c.processMessage(msgType, serialNumber, uri, data)
}

// processMessage 处理消息内容
func (c *Connection) processMessage(msgType byte, serialNumber uint64, uri string, data []byte) error {
	// 根据消息类型处理
	switch msgType {
	case 1: // REGISTER
		log.Printf("📝 Register message from %s", c.remoteIP)
		c.mu.Lock()
		// 使用 uri 作为 clientID
		c.clientID = uri
		c.handshaked = true
		c.mu.Unlock()

		// 注册到 NAT 管理器
		c.natManager.RegisterClient(c.clientID, "", nil, c)

		log.Printf("🤝 Sending register response to %s", c.remoteIP)
		// 发送注册响应
		err := c.sendResponse(msgType, serialNumber, map[string]interface{}{
			"status":  200,
			"message": "success",
		})
		if err != nil {
			log.Printf("❌ Failed to send register response: %v", err)
		}
		return err
	case 2: // INVOKE
		log.Printf("🔄 Invoke message from %s", c.remoteIP)
	case 7: // HEARTBEAT
		log.Printf("💓 Heartbeat from %s", c.remoteIP)
	default:
		log.Printf("❓ Unknown message type %d from %s", msgType, c.remoteIP)
	}

	return nil
}

func getTypeString(msgType byte) string {
	switch msgType {
	case 1:
		return "REGISTER"
	case 2:
		return "INVOKE"
	case 7:
		return "HEARTBEAT"
	default:
		return "UNKNOWN"
	}
}

func (c *Connection) sendResponse(msgType byte, serialNumber uint64, data interface{}) error {
	c.mu.RLock()
	if c.conn == nil {
		c.mu.RUnlock()
		return fmt.Errorf("connection closed")
	}
	conn := c.conn
	c.mu.RUnlock()

	// 序列化响应数据
	var jsonData []byte
	var err error
	if data != nil {
		jsonData, err = sonic.Marshal(data)
		if err != nil {
			return fmt.Errorf("marshal response failed: %v", err)
		}
	}

	// 计算消息总长度: type(1) + serialNumber(8) + uriLen(1) + uri(0) + data
	totalLen := 10 + len(jsonData)

	// 写入总长度
	lenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(lenBuf, uint32(totalLen-4))

	// 构造完整的响应消息
	writer := conn.Writer()
	if writer == nil {
		return fmt.Errorf("connection writer is nil")
	}

	// 写入总长度
	if _, err := writer.WriteBinary(lenBuf); err != nil {
		return fmt.Errorf("write length failed: %v", err)
	}

	// 写入消息类型
	if _, err := writer.WriteBinary([]byte{msgType}); err != nil {
		return fmt.Errorf("write type failed: %v", err)
	}

	// 写入序列号
	serialBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(serialBuf, serialNumber)
	if _, err := writer.WriteBinary(serialBuf); err != nil {
		return fmt.Errorf("write serial failed: %v", err)
	}

	// 写入空 URI (长度为0)
	if _, err := writer.WriteBinary([]byte{0}); err != nil {
		return fmt.Errorf("write uri length failed: %v", err)
	}

	// 写入响应数据
	if len(jsonData) > 0 {
		if _, err := writer.WriteBinary(jsonData); err != nil {
			return fmt.Errorf("write data failed: %v", err)
		}
	}

	// 刷新缓冲区
	if err := writer.Flush(); err != nil {
		return fmt.Errorf("flush failed: %v", err)
	}

	return nil
}

// 实现 model.Connection 接口
func (c *Connection) GetClientID() string {
	return c.clientID
}

func (c *Connection) GetGroupID() string {
	return c.groupID
}

func (c *Connection) GetTags() []string {
	return c.tags
}

func (c *Connection) SendMessage(msgType byte, serialNumber uint64, data interface{}) error {
	return c.sendResponse(msgType, serialNumber, data)
}
