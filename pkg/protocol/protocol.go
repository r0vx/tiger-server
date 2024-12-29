package protocol

// 消息类型常量
const (
	TYPE_REGISTER  = byte(0x01) // 注册消息
	TYPE_INVOKE    = byte(0x02) // 调用消息
	TYPE_RESPONSE  = byte(0x03) // 响应消息
	TYPE_FORWARD   = byte(0x04) // 转发消息
	TYPE_HEARTBEAT = byte(0x07) // 心跳消息
)

// SekiroMessage 定义了消息结构
type SekiroMessage struct {
	Type         byte   // 消息类型
	SerialNumber uint64 // 序列号
	Extra        string // 额外信息
	Data         []byte // 消息数据
}

// GetMessageTypeName 获取消息类型名称
func GetMessageTypeName(msgType byte) string {
	switch msgType {
	case TYPE_REGISTER:
		return "REGISTER"
	case TYPE_INVOKE:
		return "INVOKE"
	case TYPE_HEARTBEAT:
		return "HEARTBEAT"
	default:
		return "UNKNOWN"
	}
}

// GetTypeString 获取消息类型字符串
func GetTypeString(msgType byte) string {
	return GetMessageTypeName(msgType)
}
