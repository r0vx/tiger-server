package protocol

import (
	"encoding/binary"
	"errors"
	"log"
)

const (
	// 消息头部固定大小
	TypeSize         = 1 // 消息类型大小
	SerialNumberSize = 8 // 流水号大小
	TotalHeaderSize  = 4 // 总长度字段大小
	MinMessageSize   = TotalHeaderSize + TypeSize + SerialNumberSize
)

// SekiroMessage 定义了与 Java 客户端兼容的消息格式
type SekiroMessage struct {
	TotalLength  uint32 // 消息总长度
	Type         uint8  // 消息类型
	SerialNumber uint64 // 流水号
	Data         []byte // protobuf 编码的消息数据
}

// Encode 将消息编码为字节流
func (m *SekiroMessage) Encode() ([]byte, error) {
	// 计算消息体总长度
	var frameLength uint32 = TypeSize + SerialNumberSize // 固定头部：类型(1) + 流水号(8)
	if len(m.Data) > 0 {
		frameLength += uint32(len(m.Data))
	}

	// 分配总空间
	totalLength := TotalHeaderSize + int(frameLength)
	buffer := make([]byte, totalLength)

	// 写入总长度(不包含长度字段自身)
	binary.BigEndian.PutUint32(buffer[0:4], frameLength)

	// 写入消息类型
	buffer[4] = m.Type

	// 写入流水号
	binary.BigEndian.PutUint64(buffer[5:13], m.SerialNumber)

	// 写入数据
	if len(m.Data) > 0 {
		copy(buffer[13:], m.Data)
	}

	return buffer, nil
}

// Decode 从字节流解码消息
func Decode(data []byte) (*SekiroMessage, error) {
	if len(data) < MinMessageSize {
		return nil, errors.New("message too short")
	}

	msg := &SekiroMessage{}

	// 读取总长度
	frameLength := binary.BigEndian.Uint32(data[0:4])
	msg.TotalLength = frameLength

	// 读取消息类型
	msg.Type = data[4]

	// 读取流水号
	msg.SerialNumber = binary.BigEndian.Uint64(data[5:13])

	// 读取数据部分
	if len(data) > 13 {
		msg.Data = data[13:]
		log.Printf("decode message: type=%d, serial=%d, data=%s",
			msg.Type, msg.SerialNumber, string(msg.Data))
	}

	return msg, nil
}

// 消息类型定义
const (
	TypeRegister     = uint8(1) // 注册消息
	TypeHeartbeat    = uint8(2) // 心跳消息
	TypeBusinessReq  = uint8(3) // 业务请求
	TypeBusinessResp = uint8(4) // 业务响应
	TypeNatMapping   = uint8(5) // NAT 映射信息
	TypeNatPunch     = uint8(6) // NAT 打洞请求
	TypeNatPunchResp = uint8(7) // NAT 打洞响应
)
