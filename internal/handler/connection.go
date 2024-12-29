package handler

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"tiger-server/internal/model"
	"tiger-server/internal/retry"
	"tiger-server/internal/service"
	"tiger-server/pkg/protocol"

	"github.com/bytedance/sonic"
	"github.com/cloudwego/netpoll"
)

type Connection struct {
	conn         netpoll.Connection
	remoteIP     string
	remotePort   int
	mu           sync.RWMutex
	clientID     string
	groupID      string
	tags         []string
	handshaked   bool
	natManager   *service.NatManager
	status       *model.ClientStatus
	statusMu     sync.RWMutex
	retryConfig  *retry.RetryConfig
	monitor      *service.Monitor
	metrics      *service.MetricsCollector
	responseChan chan interface{} // 用于等待响应
	done         chan struct{}    // 用于通知连接关闭

	// 重连相关
	reconnectConfig *ReconnectConfig
	retryCount      int       // 当前重试次数
	lastConnected   time.Time // 上次连接时间
	reconnecting    bool      // 是否正在重连
}

// ReconnectConfig 重连配置
type ReconnectConfig struct {
	MaxRetries    int           // 最大重试次数
	RetryInterval time.Duration // 重试间隔
	BackoffFactor float64       // 退避因子
	MaxInterval   time.Duration // 最大重试间隔
}

// connect 建立新连接
func (c *Connection) connect() (netpoll.Connection, error) {
	// 创建新的连接
	dialer := netpoll.NewDialer()
	conn, err := dialer.DialConnection("tcp", c.remoteIP+":"+strconv.Itoa(c.remotePort), time.Second*5)
	if err != nil {
		return nil, fmt.Errorf("dial failed: %w", err)
	}
	return conn, nil
}

// updateConnection 更新连接
func (c *Connection) updateConnection(newConn netpoll.Connection) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 关闭旧连接
	if c.conn != nil {
		c.conn.Close()
	}

	// 更新为新连接
	c.conn = newConn
	c.lastConnected = time.Now()

	// 重置状态
	c.handshaked = false
	c.responseChan = make(chan interface{}, 10)
	c.done = make(chan struct{})

	// 启动心跳
	go c.heartbeat()
}

// notifyDisconnected 通知连接彻底断开
func (c *Connection) notifyDisconnected() {
	c.statusMu.Lock()
	if c.status != nil {
		c.status.Online = false
		c.status.DisconnectTime = time.Now().Unix()
	}
	c.statusMu.Unlock()

	// 通知 NAT 管理器
	if c.natManager != nil {
		c.natManager.HandleClientDisconnect(c.clientID)
	}
}

// OnRequest 处理读事件
func (c *Connection) OnRequest(ctx context.Context, conn netpoll.Connection) error {
	// 记录连接
	c.metrics.RecordConnection(true)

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

	// 如果是响应消息，发送到响应通道
	if msgType == 3 { // RESPONSE
		log.Printf("📥 Received response message from %s", c.remoteIP)
		var response interface{}
		if err := sonic.Unmarshal(data, &response); err != nil {
			log.Printf("❌ Failed to unmarshal response: %v", err)
			return err
		}
		log.Printf("📤 Sending response to channel: %+v", response)
		c.responseChan <- response
		return nil
	}

	return c.processMessage(msgType, serialNumber, uri, data)
}

// processMessage 处理消息内容
func (c *Connection) processMessage(msgType byte, serialNumber uint64, uri string, data []byte) error {
	start := time.Now()
	var err error

	// 记录请求
	c.metrics.RecordRequest(time.Since(start), err)

	switch msgType {
	case 1: // REGISTER
		log.Printf("📝 Register message from %s", c.remoteIP)
		log.Printf("📦 Raw register data: %s", string(data))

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

		// 如果注册数据为空，使用默认值
		if len(data) == 0 {
			c.status = &model.ClientStatus{
				ClientID:      c.clientID,
				GroupID:       c.groupID,
				Online:        true,
				ConnectTime:   time.Now().Unix(),
				IP:            strings.Split(c.remoteIP, ":")[0],
				LastHeartbeat: time.Now().Unix(),
				Version:       "unknown",
				SystemInfo: struct {
					OS       string  `json:"os"`
					Arch     string  `json:"arch"`
					Memory   int64   `json:"memory"`
					CPUUsage float64 `json:"cpuUsage"`
				}{
					OS:       "unknown",
					Arch:     "unknown",
					Memory:   0,
					CPUUsage: 0,
				},
			}
		}

		// 解析注册信息
		var registerInfo struct {
			Version string `json:"version"`
			System  struct {
				OS       string  `json:"os"`
				Arch     string  `json:"arch"`
				Memory   int64   `json:"memory"`
				CPUUsage float64 `json:"cpuUsage"`
			} `json:"systemInfo"`
		}
		if err := sonic.Unmarshal(data, &registerInfo); err != nil {
			log.Printf("❌ Failed to parse register info: %v", err)
			log.Printf("❌ Register info is empty, using defaults")
			registerInfo.Version = "unknown"
			registerInfo.System.OS = "unknown"
			registerInfo.System.Arch = "unknown"
		}

		// 初始化客户端状态
		c.initStatus(&registerInfo)

		// 注册到 NAT 管理器
		c.natManager.RegisterClient(c.clientID, c.groupID, nil, c)

		log.Printf("🤝 Sending register response to %s", c.remoteIP)
		// 发送注册响应
		err = c.sendWithRetry(msgType, serialNumber, map[string]interface{}{
			"status":  200,
			"message": "success",
		})
		if err != nil {
			log.Printf("❌ Failed to send register response: %v", err)
		}

		// 记录初始资源使用
		c.monitor.RecordResourceUsage(&model.ResourceMetrics{
			ClientID:      c.clientID,
			CPUUsage:      0,
			MemoryUsage:   0,
			ConnectionNum: 1,
			QPS:           0,
		})
	case 2: // INVOKE
		log.Printf("🔄 Invoke message from %s, target: %s", c.remoteIP, uri)
		err = c.handleInvoke(msgType, serialNumber, uri, data)
		// 记录调用指标
		c.monitor.RecordAPICall(uri, time.Since(start), err)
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
		err = c.sendResponse(msgType, serialNumber, &model.NatPunchResponse{
			Status:     200,
			Message:    "success",
			TargetIP:   targetClient.GetRemoteIP(),
			TargetPort: targetClient.GetRemotePort(),
		})
	case 7: // HEARTBEAT
		log.Printf("💓 Heartbeat from %s", c.remoteIP)
		// 更新心跳时间
		c.updateHeartbeat()

		// 更新资源使用情况
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		c.monitor.RecordResourceUsage(&model.ResourceMetrics{
			ClientID:      c.clientID,
			CPUUsage:      service.GetCPUUsage(),
			MemoryUsage:   int64(m.Alloc),
			ConnectionNum: 1,
			QPS:           float64(c.metrics.GetTotalRequests()) / 60.0, // 每分钟请求数
		})
	default:
		log.Printf("❓ Unknown message type %d from %s", msgType, c.remoteIP)
	}

	return err
}

// handleInvoke 处理调用请求
func (c *Connection) handleInvoke(msgType byte, serialNumber uint64, uri string, data []byte) error {
	log.Printf("📦 Raw invoke data: %s", string(data))

	// 这是客户端的响应消息，不需要再转发
	if uri == "application/json; charset=utf-8" {
		log.Printf("📥 Received response from client")
		return c.handleResponse(serialNumber, data)
	}

	// 检查目标客户端是否在线
	targetClient := c.natManager.GetClientByID(uri)
	if targetClient == nil {
		log.Printf("❌ Target client not found: %s", uri)
		return c.sendResponse(msgType, serialNumber, map[string]interface{}{
			"status": 404,
			"error":  "target client not found",
		})
	}

	// 检查目标客户端状态
	status := targetClient.GetStatus()
	if status == nil || !status.Online {
		log.Printf("❌ Target client is offline: %s", uri)
		return c.sendResponse(msgType, serialNumber, map[string]interface{}{
			"status": 503,
			"error":  "target client is offline",
		})
	}

	// 解析调用请求
	var invokeReq struct {
		Method string      `json:"method"`
		Params interface{} `json:"params"`
	}
	if err := sonic.Unmarshal(data, &invokeReq); err != nil {
		log.Printf("❌ Failed to unmarshal invoke request: %v", err)
		return c.sendResponse(msgType, serialNumber, map[string]interface{}{
			"status": 400,
			"error":  "invalid request format",
		})
	}

	// 转发请求给目标客户端
	log.Printf("🔄 Forwarding request to client: %s, method: %s", uri, invokeReq.Method)

	// 设置更长的超时时间
	c.conn.SetReadTimeout(time.Minute * 5)
	c.conn.SetIdleTimeout(time.Minute * 10)

	// 直接转发原始消息
	var requestMsg interface{}
	if err := sonic.Unmarshal(data, &requestMsg); err != nil {
		log.Printf("❌ Failed to unmarshal request data: %v", err)
		return c.sendResponse(msgType, serialNumber, map[string]interface{}{
			"status": 400,
			"error":  "invalid request format",
		})
	}

	log.Printf("📤 Sending request message: %+v", requestMsg)

	// 使用带重试的发送方法
	if err := targetClient.(*Connection).sendWithRetry(msgType, serialNumber, requestMsg); err != nil {
		log.Printf("❌ Failed to send request: %v", err)
		return c.sendResponse(msgType, serialNumber, map[string]interface{}{
			"status": 500,
			"error":  "failed to send request to target client",
		})
	}

	// 等待响应
	response, err := targetClient.(*Connection).WaitResponse(time.Second * 30)
	if err != nil {
		log.Printf("❌ Failed to get response: %v", err)
		return c.sendResponse(msgType, serialNumber, map[string]interface{}{
			"status": 500,
			"error":  err.Error(),
		})
	}

	// 转发响应给调用方
	return c.sendResponse(msgType, serialNumber, response)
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
	jsonData, err := sonic.Marshal(data)
	if err != nil {
		return fmt.Errorf("marshal data: %w", err)
	}

	msg := &protocol.SekiroMessage{
		Type:         msgType,
		SerialNumber: serialNumber,
		Extra:        "",
		Data:         jsonData,
	}
	return c.SendMessage(msg)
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

func (c *Connection) SendMessage(msg *protocol.SekiroMessage) error {
	// 检查连接状态
	if !c.handshaked {
		log.Printf("❌ Connection not handshaked")
		return fmt.Errorf("connection not handshaked")
	}

	// 消息格式：[总长度4字节][类型1字节][序列号8字节][URI长度1字节][URI][数据]
	bodyLen := 1 + 8 + 1 + len(msg.Extra) + len(msg.Data)

	// 写入总长度
	lenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(lenBuf, uint32(bodyLen))

	// 构造完整的响应消息
	writer := c.conn.Writer()
	if writer == nil {
		return fmt.Errorf("connection writer is nil")
	}

	// 写入总长度
	if _, err := writer.WriteBinary(lenBuf); err != nil {
		return fmt.Errorf("write length failed: %v", err)
	}

	// 写入消息类型
	if _, err := writer.WriteBinary([]byte{msg.Type}); err != nil {
		return fmt.Errorf("write type failed: %v", err)
	}

	// 写入序列号
	serialBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(serialBuf, msg.SerialNumber)
	if _, err := writer.WriteBinary(serialBuf); err != nil {
		return fmt.Errorf("write serial failed: %v", err)
	}

	// 写入 URI 长度
	if _, err := writer.WriteBinary([]byte{byte(len(msg.Extra))}); err != nil {
		return fmt.Errorf("write uri length failed: %v", err)
	}

	// 写入 URI
	if _, err := writer.WriteBinary([]byte(msg.Extra)); err != nil {
		return fmt.Errorf("write uri failed: %v", err)
	}

	// 写入数据
	if len(msg.Data) > 0 {
		if _, err := writer.WriteBinary(msg.Data); err != nil {
			return fmt.Errorf("write data failed: %v", err)
		}
	}

	// 打印完整的消息内容
	log.Printf("📦 Complete message:")
	log.Printf("Body length: %d", bodyLen)
	log.Printf("Total length: %d", bodyLen+4)
	log.Printf("Message type: %d (%s)", msg.Type, protocol.GetTypeString(msg.Type))
	log.Printf("Serial number: %d", msg.SerialNumber)
	log.Printf("Data length: %d", len(msg.Data))
	log.Printf("Data: %s", string(msg.Data))
	log.Printf("Data (hex): %s", bytesToHex(msg.Data))

	// 刷新缓冲区
	if err := writer.Flush(); err != nil {
		return fmt.Errorf("flush failed: %v", err)
	}

	return nil
}

// 添加辅助函数
func bytesToHex(data []byte) string {
	var sb strings.Builder
	for _, b := range data {
		sb.WriteString(fmt.Sprintf("%02X ", b))
	}
	return sb.String()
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

func (c *Connection) initStatus(info *struct {
	Version string `json:"version"`
	System  struct {
		OS       string  `json:"os"`
		Arch     string  `json:"arch"`
		Memory   int64   `json:"memory"`
		CPUUsage float64 `json:"cpuUsage"`
	} `json:"systemInfo"`
}) {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()

	now := time.Now().Unix()
	log.Printf("📅 Client connected at: %s", time.Unix(now, 0).Format(time.RFC3339))

	c.status = &model.ClientStatus{
		ClientID:      c.clientID,
		GroupID:       c.groupID,
		Online:        true,
		ConnectTime:   now,
		IP:            strings.Split(c.remoteIP, ":")[0],
		LastHeartbeat: now,
		Version:       info.Version,
		SystemInfo:    info.System,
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

// isConnected 检查连接是否有效
func (c *Connection) isConnected() bool {
	if c.conn == nil {
		return false
	}
	// 尝试获取 Writer，如果失败说明连接已断开
	writer := c.conn.Writer()
	return writer != nil
}

// WaitResponse 等待响应
func (c *Connection) WaitResponse(timeout time.Duration) (interface{}, error) {
	log.Printf("⏳ Waiting for response from %s", c.remoteIP)

	retries := 0
	maxRetries := 3

	for retries < maxRetries {
		select {
		case response := <-c.responseChan:
			log.Printf("✅ Got response: %+v", response)
			return response, nil
		case <-time.After(timeout):
			retries++
			if retries >= maxRetries {
				log.Printf("⌛ Response timeout from %s", c.remoteIP)
				return nil, fmt.Errorf("response timeout")
			}
			log.Printf("⚠️ Retry %d/%d waiting for response", retries, maxRetries)
		case <-c.done:
			log.Printf("❌ Connection closed while waiting for response from %s", c.remoteIP)
			return nil, fmt.Errorf("connection closed")
		}
	}

	return nil, fmt.Errorf("max retries exceeded")
}

// 初始化连接时
func (c *Connection) init() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.responseChan = make(chan interface{}, 10)
	c.done = make(chan struct{})

	// 初始化重连配置
	c.reconnectConfig = &ReconnectConfig{
		MaxRetries:    5,
		RetryInterval: time.Second,
		BackoffFactor: 2.0,
		MaxInterval:   time.Minute,
	}

	// 启动心跳
	go c.heartbeat()
}

func (c *Connection) heartbeat() {
	ticker := time.NewTicker(time.Second * 30)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := c.sendHeartbeat(); err != nil {
				log.Printf("❌ Heartbeat failed: %v", err)
				// 心跳失败，可能连接已断开
				c.OnDisconnected()
				return
			}
		case <-c.done:
			return
		}
	}
}

func (c *Connection) sendHeartbeat() error {
	msg := &protocol.SekiroMessage{
		Type:         protocol.TYPE_HEARTBEAT,
		SerialNumber: 0,
		Extra:        "",
		Data:         []byte(fmt.Sprintf(`{"time":%d}`, time.Now().Unix())),
	}
	return c.SendMessage(msg)
}

// 在连接关闭时
func (c *Connection) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 记录离线状态
	c.statusMu.Lock()
	if c.status != nil {
		now := time.Now().Unix()
		c.status.Online = false
		c.status.DisconnectTime = now
		c.status.LastOnlineTime = c.status.LastHeartbeat
		log.Printf("📴 Client offline: %s, last online: %d", c.clientID, c.status.LastOnlineTime)
	}
	c.statusMu.Unlock()

	// 避免重复关闭
	if c.done == nil {
		return nil
	}
	close(c.done)
	c.done = nil
	return nil
}

func (c *Connection) SendInvoke(action string, params interface{}, callback func(interface{})) (interface{}, error) {
	// 生成序列号
	serialNumber := uint64(1)

	// 创建任务记录
	record := &model.InvokeRecord{
		ClientID:     c.clientID,
		Group:        c.groupID,
		SerialNumber: serialNumber,
		AddTime:      time.Now().Unix(),
		ResponseChan: make(chan interface{}, 1),
		Callback:     callback, // 保存回调函数
	}

	// 注册任务
	service.GetInstance().RegisterTask(record)

	// 构造请求参数
	paramContent := fmt.Sprintf(`{"action":"%s","group":"%s"}`, action, c.groupID)

	// 发送消息
	var err error
	msg := &protocol.SekiroMessage{
		Type:         protocol.TYPE_INVOKE,
		SerialNumber: serialNumber,
		Extra:        "",
		Data:         []byte(paramContent),
	}
	err = c.SendMessage(msg)
	if err != nil {
		return nil, fmt.Errorf("send message: %w", err)
	}

	// 如果有回调函数，使用异步方式
	if callback != nil {
		go func() {
			response, err := record.WaitResponse(30 * time.Second)
			if err != nil {
				callback(map[string]interface{}{
					"status": -1,
					"error":  err.Error(),
				})
				return
			}
			callback(response)
		}()
		return nil, nil
	}

	// 同步等待响应
	return record.WaitResponse(30 * time.Second)
}

// 处理响应消息
func (c *Connection) handleResponse(serialNumber uint64, data []byte) error {
	log.Printf("📥 Handling response: serialNumber=%d, data=%s", serialNumber, string(data))

	// 生成任务 key
	taskKey := fmt.Sprintf("%s-%s-%d", c.clientID, c.groupID, serialNumber)
	log.Printf("🔑 Task key: %s", taskKey)

	var response interface{}
	if err := sonic.Unmarshal(data, &response); err != nil {
		log.Printf("❌ Failed to unmarshal response: %v", err)
		return err
	}

	// 获取并删除任务记录
	record := service.GetInstance().RemoveTask(taskKey)
	if record == nil {
		log.Printf("❌ Task not found: %s", taskKey)
		return fmt.Errorf("task not found")
	}

	// 如果有回调函数，调用回调
	if record.Callback != nil {
		record.Callback(response)
	} else {
		// 通知响应到达
		log.Printf("📤 Forwarding response to task registry: clientId=%s, serialNumber=%d", c.clientID, serialNumber)
		record.ResponseChan <- response
	}

	return nil
}

// Reconnect 尝试重新连接
func (c *Connection) Reconnect() error {
	c.mu.Lock()
	if c.reconnecting {
		c.mu.Unlock()
		return fmt.Errorf("already reconnecting")
	}
	c.reconnecting = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.reconnecting = false
		c.mu.Unlock()
	}()

	interval := c.reconnectConfig.RetryInterval
	for c.retryCount < c.reconnectConfig.MaxRetries {
		log.Printf("🔄 Attempting to reconnect %s (attempt %d/%d)", c.clientID, c.retryCount+1, c.reconnectConfig.MaxRetries)

		// 尝试建立新连接
		newConn, err := c.connect()
		if err == nil {
			// 更新连接
			c.updateConnection(newConn)
			c.retryCount = 0
			c.lastConnected = time.Now()
			log.Printf("✅ Successfully reconnected %s", c.clientID)
			return nil
		}

		c.retryCount++
		// 使用指数退避
		backoff := float64(interval) * math.Pow(c.reconnectConfig.BackoffFactor, float64(c.retryCount-1))
		if backoff > float64(c.reconnectConfig.MaxInterval) {
			backoff = float64(c.reconnectConfig.MaxInterval)
		}
		interval = time.Duration(backoff)

		log.Printf("❌ Reconnect failed: %v, waiting %v before next attempt", err, interval)
		time.Sleep(interval)
	}

	return fmt.Errorf("max reconnection attempts reached")
}

// 在连接断开时自动重连
func (c *Connection) handleDisconnect() {
	log.Printf("📡 Connection lost for %s, starting reconnect process", c.clientID)
	go func() {
		if err := c.Reconnect(); err != nil {
			log.Printf("❌ Failed to reconnect %s: %v", c.clientID, err)
			// 通知上层连接彻底断开
			c.notifyDisconnected()
		}
	}()
}

// 在检测到连接断开时调用
func (c *Connection) OnDisconnected() {
	c.mu.Lock()
	wasConnected := c.isConnected()
	c.mu.Unlock()

	if wasConnected {
		c.handleDisconnect()
	}
}
