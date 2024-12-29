package handler

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"tiger-server/internal/model"
	"tiger-server/internal/retry"
	"tiger-server/internal/service"

	"github.com/bytedance/sonic"
	"github.com/cloudwego/netpoll"
)

type Connection struct {
	conn        netpoll.Connection
	remoteIP    string
	remotePort  int
	mu          sync.RWMutex
	clientID    string
	groupID     string
	tags        []string
	handshaked  bool
	natManager  *service.NatManager
	status      *model.ClientStatus
	statusMu    sync.RWMutex
	retryConfig *retry.RetryConfig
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
	lenData, err := c.readWithRetry(reader, 4)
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

	// 读取消息类型
	typeData, err := c.readWithRetry(reader, 1)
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
		// 解析 clientId@groupId 格式
		parts := strings.Split(uri, "@")
		if len(parts) == 2 {
			c.clientID = parts[0]
			c.groupID = parts[1]
		} else {
			c.clientID = uri
		}
		c.handshaked = true
		c.mu.Unlock()

		// 初始化客户端状态
		c.initStatus()

		// 注册到 NAT 管理器
		c.natManager.RegisterClient(c.clientID, c.groupID, nil, c)

		log.Printf("🤝 Sending register response to %s", c.remoteIP)
		// 发送注册响应
		err := c.sendWithRetry(msgType, serialNumber, map[string]interface{}{
			"status":  200,
			"message": "success",
		})
		if err != nil {
			log.Printf("❌ Failed to send register response: %v", err)
		}
		return err
	case 2: // INVOKE
		log.Printf("🔄 Invoke message from %s, target: %s", c.remoteIP, uri)
		// 解析调用请求
		var invokeReq struct {
			Method string      `json:"method"`
			Params interface{} `json:"params"`
		}
		if err := sonic.Unmarshal(data, &invokeReq); err != nil {
			return c.sendResponse(msgType, serialNumber, map[string]interface{}{
				"status": 400,
				"error":  "invalid request format",
			})
		}

		// 查找目标客户端
		targetClient := c.natManager.GetClientByID(uri)
		if targetClient == nil {
			return c.sendResponse(msgType, serialNumber, map[string]interface{}{
				"status": 404,
				"error":  "target client not found",
			})
		}

		// 转发请求给目标客户端
		return targetClient.SendMessage(msgType, serialNumber, map[string]interface{}{
			"method": invokeReq.Method,
			"params": invokeReq.Params,
			"from":   c.clientID,
		})
	case 6: // NAT_PUNCH
		log.Printf("🔨 NAT punch request from %s to %s", c.remoteIP, uri)
		// 解析打洞请求
		var punchReq model.NatPunchRequest
		if err := sonic.Unmarshal(data, &punchReq); err != nil {
			return err
		}

		// 查找目标客户端
		targetClient := c.natManager.GetClientByID(punchReq.TargetID)
		if targetClient == nil {
			return c.sendResponse(msgType, serialNumber, map[string]interface{}{
				"status":  404,
				"message": "target client not found",
			})
		}

		// 发送打洞响应
		return c.sendResponse(msgType, serialNumber, &model.NatPunchResponse{
			Status:     200,
			Message:    "success",
			TargetIP:   targetClient.GetRemoteIP(),
			TargetPort: targetClient.GetRemotePort(),
		})
	case 7: // HEARTBEAT
		log.Printf("💓 Heartbeat from %s", c.remoteIP)
		// 更新心跳时间
		c.updateHeartbeat()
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

// GetRemoteIP 获取远程 IP
func (c *Connection) GetRemoteIP() string {
	return c.remoteIP
}

// GetRemotePort 获取远程端口
func (c *Connection) GetRemotePort() int {
	_, portStr, _ := net.SplitHostPort(c.conn.RemoteAddr().String())
	port, _ := strconv.Atoi(portStr)
	return port
}

func (c *Connection) initStatus() {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()

	c.status = &model.ClientStatus{
		ClientID:      c.clientID,
		GroupID:       c.groupID,
		Online:        true,
		ConnectTime:   time.Now().Unix(),
		IP:            c.remoteIP,
		LastHeartbeat: time.Now().Unix(),
	}
}

func (c *Connection) updateHeartbeat() {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()
	c.status.LastHeartbeat = time.Now().Unix()
}

func (c *Connection) GetStatus() *model.ClientStatus {
	c.statusMu.RLock()
	defer c.statusMu.RUnlock()
	return c.status
}

// readWithRetry 带重试的读取
func (c *Connection) readWithRetry(reader netpoll.Reader, size int) ([]byte, error) {
	var retries int
	for {
		data, err := reader.Next(size)
		if err == nil {
			return data, nil
		}

		// 判断错误类型
		if isTemporaryError(err) && retries < c.retryConfig.MaxRetries {
			retries++
			log.Printf("⚠️ Retry reading: %d/%d", retries, c.retryConfig.MaxRetries)
			time.Sleep(c.retryConfig.Backoff(retries))
			continue
		}
		return nil, err
	}
}

// sendWithRetry 带重试的发送
func (c *Connection) sendWithRetry(msgType byte, serialNumber uint64, data interface{}) error {
	var retries int
	for {
		err := c.sendResponse(msgType, serialNumber, data)
		if err == nil {
			return nil
		}

		// 判断错误类型
		if isNetworkError(err) && retries < c.retryConfig.MaxRetries {
			retries++
			log.Printf("⚠️ Retry sending: %d/%d", retries, c.retryConfig.MaxRetries)
			time.Sleep(c.retryConfig.Backoff(retries))
			continue
		}
		return err
	}
}

// isTemporaryError 判断是否为临时错误
func isTemporaryError(err error) bool {
	if ne, ok := err.(net.Error); ok {
		return ne.Temporary()
	}
	return false
}

// isNetworkError 判断是否为网络错误
func isNetworkError(err error) bool {
	if _, ok := err.(net.Error); ok {
		return true
	}
	return false
}
