// Package cartmq 通信层 - QUIC + FlatBuffers 传输
// QUIC 流隔离设计:
//
//	Stream 0: 控制流 (Funnel 语句、创建/订阅请求)
//	Stream 1: WAL 同步流
//	Stream 2+: 数据流
//
// FlatBuffers 零拷贝链路全生命周期免反序列化
package network

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// 协议常量
// ============================================================================

const (
	// QUIC Stream 类型
	StreamTypeControl = 0 // Funnel DSL 命令
	StreamTypeWALSync = 1 // WAL 同步
	StreamTypeData    = 2 // 数据流 (起始)

	// 帧类型
	FrameTypePublish    byte = 0x01
	FrameTypeSubscribe  byte = 0x02
	FrameTypeAck        byte = 0x03
	FrameTypePull       byte = 0x04
	FrameTypePullResp   byte = 0x05
	FrameTypeFunnelStmt byte = 0x06
	FrameTypeError      byte = 0xFF

	// 最大帧大小
	MaxFrameSize = 4 * 1024 * 1024 // 4MB
)

// ============================================================================
// 帧格式
// ============================================================================
// [Magic:2] [Version:1] [FrameType:1] [StreamID:4] [Seq:8]
// [PayloadLen:4] [Payload:var] [CRC32:4]
// ============================================================================

const (
	frameMagic      = 0x434D // "CM" = CartMQ
	frameVersion    = 1
	frameHeaderSize = 2 + 1 + 1 + 4 + 8 + 4 // 20 bytes
)

// Frame QUIC 传输帧
type Frame struct {
	StreamID  uint32
	Sequence  uint64
	FrameType byte
	Payload   []byte
}

// Encode 编码帧到字节
func (f *Frame) Encode() []byte {
	payloadLen := len(f.Payload)
	totalLen := frameHeaderSize + payloadLen + 4 // + CRC32

	buf := make([]byte, totalLen)

	// Magic
	binary.LittleEndian.PutUint16(buf[0:], frameMagic)
	// Version
	buf[2] = frameVersion
	// FrameType
	buf[3] = f.FrameType
	// StreamID
	binary.LittleEndian.PutUint32(buf[4:], f.StreamID)
	// Sequence
	binary.LittleEndian.PutUint64(buf[8:], f.Sequence)
	// PayloadLen
	binary.LittleEndian.PutUint32(buf[16:], uint32(payloadLen))
	// Payload
	copy(buf[20:], f.Payload)
	// CRC32
	crc := types.CRC32Checksum(buf[:20+payloadLen])
	binary.LittleEndian.PutUint32(buf[20+payloadLen:], crc)

	return buf
}

// DecodeFrame 从字节解码帧
func DecodeFrame(data []byte) (*Frame, error) {
	if len(data) < frameHeaderSize {
		return nil, fmt.Errorf("frame too short: %d bytes", len(data))
	}

	magic := binary.LittleEndian.Uint16(data[0:])
	if magic != frameMagic {
		return nil, fmt.Errorf("invalid frame magic: 0x%04X", magic)
	}

	version := data[2]
	if version != frameVersion {
		return nil, fmt.Errorf("unsupported frame version: %d", version)
	}

	frameType := data[3]
	streamID := binary.LittleEndian.Uint32(data[4:])
	seq := binary.LittleEndian.Uint64(data[8:])
	payloadLen := binary.LittleEndian.Uint32(data[16:])

	if uint32(len(data)) < frameHeaderSize+payloadLen+4 {
		return nil, fmt.Errorf("frame payload truncated")
	}

	payload := make([]byte, payloadLen)
	copy(payload, data[20:20+payloadLen])

	return &Frame{
		StreamID:  streamID,
		Sequence:  seq,
		FrameType: frameType,
		Payload:   payload,
	}, nil
}

// ============================================================================
// FlatBuffers 工具
// ============================================================================

// FlatBufferReader FlatBuffers 零拷贝读取器
// 仅通过指针和偏移操作，从不反序列化
type FlatBufferReader struct {
	data []byte
}

// NewFlatBufferReader 创建读取器
func NewFlatBufferReader(data []byte) *FlatBufferReader {
	return &FlatBufferReader{data: data}
}

// ReadStringAt 在指定偏移处读取字符串 (零拷贝)
func (r *FlatBufferReader) ReadStringAt(offset int) (string, error) {
	if offset < 0 || offset+4 > len(r.data) {
		return "", fmt.Errorf("offset out of bounds")
	}
	strLen := int(binary.LittleEndian.Uint32(r.data[offset:]))
	if offset+4+strLen > len(r.data) {
		return "", fmt.Errorf("string length out of bounds")
	}
	return string(r.data[offset+4 : offset+4+strLen]), nil
}

// ReadIntAt 在指定偏移处读取整数
func (r *FlatBufferReader) ReadIntAt(offset int) (int64, error) {
	if offset < 0 || offset+8 > len(r.data) {
		return 0, fmt.Errorf("offset out of bounds")
	}
	return int64(binary.LittleEndian.Uint64(r.data[offset:])), nil
}

// ReadFloatAt 在指定偏移处读取浮点数
func (r *FlatBufferReader) ReadFloatAt(offset int) (float64, error) {
	if offset < 0 || offset+8 > len(r.data) {
		return 0, fmt.Errorf("offset out of bounds")
	}
	bits := binary.LittleEndian.Uint64(r.data[offset:])
	return float64FromBits(bits), nil
}

// Slice 返回子切片 (零拷贝)
func (r *FlatBufferReader) Slice(offset, length int) []byte {
	if offset < 0 || offset+length > len(r.data) {
		return nil
	}
	return r.data[offset : offset+length]
}

func float64FromBits(bits uint64) float64 {
	return math.Float64frombits(bits)
}

// FlatBufferWriter FlatBuffers 写入器
type FlatBufferWriter struct {
	buf []byte
}

// NewFlatBufferWriter 创建写入器
func NewFlatBufferWriter(capacity int) *FlatBufferWriter {
	return &FlatBufferWriter{
		buf: make([]byte, 0, capacity),
	}
}

// WriteString 写入字符串
func (w *FlatBufferWriter) WriteString(s string) int {
	off := len(w.buf)
	strLen := make([]byte, 4)
	binary.LittleEndian.PutUint32(strLen, uint32(len(s)))
	w.buf = append(w.buf, strLen...)
	w.buf = append(w.buf, s...)
	return off
}

// WriteInt 写入整数
func (w *FlatBufferWriter) WriteInt(v int64) int {
	off := len(w.buf)
	intBytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(intBytes, uint64(v))
	w.buf = append(w.buf, intBytes...)
	return off
}

// Finish 完成写入，返回完整字节
func (w *FlatBufferWriter) Finish() []byte {
	return w.buf
}

// ============================================================================
// QUIC 连接管理
// ============================================================================

// Connection QUIC 连接抽象
// 实际生产环境使用 github.com/quic-go/quic-go
// 此处提供接口抽象以便适配
type Connection interface {
	// OpenStream 打开一个流
	OpenStream() (QuicStream, error)
	// AcceptStream 接受流
	AcceptStream(ctx context.Context) (QuicStream, error)
	// Close 关闭连接
	Close() error
	// RemoteAddr 对端地址
	RemoteAddr() net.Addr
}

// QuicStream QUIC 流接口
type QuicStream interface {
	io.ReadWriteCloser
	// StreamID 流 ID
	StreamID() uint32
	// SetDeadline 设置截止时间
	SetDeadline(t time.Time) error
}

// ============================================================================
// QUIC 服务器
// ============================================================================

// QUICServer QUIC 服务器
type QUICServer struct {
	addr     string
	listener net.Listener // 实际应是 quic.Listener
	handler  ConnectionHandler
	conns    map[string]Connection
	connsMu  sync.RWMutex
	maxConns int

	closeCh chan struct{}
	running atomic.Bool
}

// ConnectionHandler 连接处理器接口
type ConnectionHandler interface {
	HandleConnection(ctx context.Context, conn Connection) error
	HandleStream(ctx context.Context, stream QuicStream, streamType int) error
	HandleFrame(ctx context.Context, frame *Frame) error
}

// NewQUICServer 创建 QUIC 服务器
func NewQUICServer(addr string, maxConns int) *QUICServer {
	return &QUICServer{
		addr:     addr,
		conns:    make(map[string]Connection),
		maxConns: maxConns,
		closeCh:  make(chan struct{}),
	}
}

// Start 启动服务器
func (s *QUICServer) Start(ctx context.Context, handler ConnectionHandler) error {
	if !s.running.CompareAndSwap(false, true) {
		return fmt.Errorf("server already running")
	}

	s.handler = handler

	// 简化: 使用 TCP 监听 (生产环境应使用 QUIC)
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	s.listener = listener

	go s.acceptLoop(ctx)
	return nil
}

func (s *QUICServer) acceptLoop(ctx context.Context) {
	for {
		select {
		case <-s.closeCh:
			return
		case <-ctx.Done():
			return
		default:
		}

		conn, err := s.listener.Accept()
		if err != nil {
			continue
		}

		s.connsMu.Lock()
		if len(s.conns) >= s.maxConns {
			s.connsMu.Unlock()
			conn.Close()
			continue
		}
		s.conns[conn.RemoteAddr().String()] = &tcpConnectionAdapter{conn: conn}
		s.connsMu.Unlock()

		go s.handleConn(ctx, conn)
	}
}

func (s *QUICServer) handleConn(ctx context.Context, raw net.Conn) {
	defer raw.Close()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// 读取帧头
		header := make([]byte, frameHeaderSize)
		_, err := io.ReadFull(raw, header)
		if err != nil {
			return
		}

		payloadLen := binary.LittleEndian.Uint32(header[16:])
		if payloadLen > MaxFrameSize {
			return
		}

		// 读取 Payload + CRC
		remaining := make([]byte, payloadLen+4)
		_, err = io.ReadFull(raw, remaining)
		if err != nil {
			return
		}

		fullFrame := append(header, remaining...)
		frame, err := DecodeFrame(fullFrame)
		if err != nil {
			continue
		}

		if s.handler != nil {
			s.handler.HandleFrame(ctx, frame)
		}
	}
}

// Stop 停止服务器
func (s *QUICServer) Stop() error {
	s.running.Store(false)
	close(s.closeCh)

	if s.listener != nil {
		s.listener.Close()
	}

	s.connsMu.Lock()
	for _, conn := range s.conns {
		conn.Close()
	}
	s.conns = make(map[string]Connection)
	s.connsMu.Unlock()

	return nil
}

// ============================================================================
// TCP 适配器 (当 QUIC 不可用时降级)
// ============================================================================

type tcpConnectionAdapter struct {
	conn net.Conn
}

func (a *tcpConnectionAdapter) OpenStream() (QuicStream, error) {
	return &tcpStreamAdapter{conn: a.conn, id: 0}, nil
}

func (a *tcpConnectionAdapter) AcceptStream(ctx context.Context) (QuicStream, error) {
	return &tcpStreamAdapter{conn: a.conn, id: 0}, nil
}

func (a *tcpConnectionAdapter) Close() error {
	return a.conn.Close()
}

func (a *tcpConnectionAdapter) RemoteAddr() net.Addr {
	return a.conn.RemoteAddr()
}

type tcpStreamAdapter struct {
	conn net.Conn
	id   uint32
}

func (s *tcpStreamAdapter) Read(p []byte) (int, error)    { return s.conn.Read(p) }
func (s *tcpStreamAdapter) Write(p []byte) (int, error)   { return s.conn.Write(p) }
func (s *tcpStreamAdapter) Close() error                  { return nil } // 不关闭底层连接
func (s *tcpStreamAdapter) StreamID() uint32              { return s.id }
func (s *tcpStreamAdapter) SetDeadline(t time.Time) error { return s.conn.SetDeadline(t) }

// ============================================================================
// 0-RTT 会话恢复
// ============================================================================

// SessionTicket 会话票据 (用于 0-RTT 重连)
type SessionTicket struct {
	ID        []byte
	ExpiresAt time.Time
	TLSState  *tls.ConnectionState
}

// SessionCache 会话缓存
type SessionCache struct {
	tickets map[string]*SessionTicket
	mu      sync.RWMutex
}

// NewSessionCache 创建会话缓存
func NewSessionCache() *SessionCache {
	return &SessionCache{
		tickets: make(map[string]*SessionTicket),
	}
}

// Store 存储会话票据
func (c *SessionCache) Store(id string, ticket *SessionTicket) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tickets[id] = ticket
}

// Load 加载会话票据
func (c *SessionCache) Load(id string) *SessionTicket {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ticket, ok := c.tickets[id]
	if !ok {
		return nil
	}
	if time.Now().After(ticket.ExpiresAt) {
		return nil
	}
	return ticket
}
