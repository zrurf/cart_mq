// CartMQ Client - 消息队列客户端 SDK
package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	cartmq "github.com/zrurf/cart_mq"
	"github.com/zrurf/cart_mq/network"
	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Client SDK
// ============================================================================

// Client CartMQ 客户端
type Client struct {
	addr string
	conn net.Conn
	seq  uint64

	// 应答映射
	pending   map[uint64]chan *network.Frame
	pendingMu sync.Mutex

	// 生命周期
	ctx     context.Context
	cancel  context.CancelFunc
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// NewClient 创建客户端
func NewClient(addr string) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		addr:    addr,
		pending: make(map[uint64]chan *network.Frame),
		ctx:     ctx,
		cancel:  cancel,
		closeCh: make(chan struct{}),
	}
}

// Connect 连接到 Broker
func (c *Client) Connect() error {
	conn, err := net.DialTimeout("tcp", c.addr, 5*time.Second)
	if err != nil {
		return fmt.Errorf("connect to %s: %w", c.addr, err)
	}
	c.conn = conn

	// 启动读取协程
	c.wg.Add(1)
	go c.readLoop()

	return nil
}

// Close 关闭连接
func (c *Client) Close() error {
	c.cancel()
	close(c.closeCh)
	c.wg.Wait()

	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// ============================================================================
// 公共 API
// ============================================================================

// Publish 发布消息
func (c *Client) Publish(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	payload := c.encodePublishPayload(msg)
	frame := &network.Frame{
		FrameType: network.FrameTypePublish,
		Sequence:  atomic.AddUint64(&c.seq, 1),
		Payload:   payload,
	}

	resp, err := c.sendAndWait(ctx, frame)
	if err != nil {
		return nil, err
	}
	return &types.PublishResult{Success: resp.FrameType != 0xFF}, nil
}

func (c *Client) Subscribe(ctx context.Context, sub *types.Subscription) error {
	payload := c.encodeSubscribePayload(sub)
	frame := &network.Frame{
		FrameType: network.FrameTypeSubscribe,
		Sequence:  atomic.AddUint64(&c.seq, 1),
		Payload:   payload,
	}

	_, err := c.sendAndWait(ctx, frame)
	return err
}

func (c *Client) Pull(ctx context.Context, subID string, batchSize int) ([]*types.Message, error) {
	payload := c.encodePullPayload(subID, batchSize)
	frame := &network.Frame{
		FrameType: network.FrameTypePull,
		Sequence:  atomic.AddUint64(&c.seq, 1),
		Payload:   payload,
	}

	result, err := c.sendAndWait(ctx, frame)
	if err != nil {
		return nil, err
	}

	return c.decodePullResponse(result.Payload)
}

func (c *Client) Ack(ctx context.Context, subID string, msgID uint64) error {
	payload := make([]byte, 8+2+len(subID))
	binary.LittleEndian.PutUint64(payload, msgID)
	binary.LittleEndian.PutUint16(payload[8:], uint16(len(subID)))
	copy(payload[10:], subID)

	frame := &network.Frame{
		FrameType: network.FrameTypeAck,
		Sequence:  atomic.AddUint64(&c.seq, 1),
		Payload:   payload,
	}

	_, err := c.sendAndWait(ctx, frame)
	return err
}

func (c *Client) ExecuteFunnel(ctx context.Context, stmt string) error {
	frame := &network.Frame{
		FrameType: network.FrameTypeFunnelStmt,
		Sequence:  atomic.AddUint64(&c.seq, 1),
		Payload:   []byte(stmt),
	}

	_, err := c.sendAndWait(ctx, frame)
	return err
}

// ============================================================================
// 内部方法
// ============================================================================

func (c *Client) sendAndWait(ctx context.Context, frame *network.Frame) (*network.Frame, error) {
	resultCh := make(chan *network.Frame, 1)
	c.pendingMu.Lock()
	c.pending[frame.Sequence] = resultCh
	c.pendingMu.Unlock()

	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, frame.Sequence)
		c.pendingMu.Unlock()
	}()

	data := frame.Encode()
	if _, err := c.conn.Write(data); err != nil {
		return nil, fmt.Errorf("send frame: %w", err)
	}

	select {
	case resp := <-resultCh:
		if resp.FrameType == network.FrameTypeError {
			return nil, fmt.Errorf("broker error: %s", string(resp.Payload))
		}
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.closeCh:
		return nil, cartmq.ErrConnectionClosed
	case <-time.After(30 * time.Second):
		return nil, cartmq.ErrTimeout
	}
}

func (c *Client) readLoop() {
	defer c.wg.Done()

	for {
		select {
		case <-c.closeCh:
			return
		default:
		}

		header := make([]byte, 20)
		_, err := io.ReadFull(c.conn, header)
		if err != nil {
			return
		}

		payloadLen := binary.LittleEndian.Uint32(header[16:])
		remaining := make([]byte, payloadLen+4)
		_, err = io.ReadFull(c.conn, remaining)
		if err != nil {
			return
		}

		fullFrame := append(header, remaining...)
		frame, err := network.DecodeFrame(fullFrame)
		if err != nil {
			continue
		}

		c.pendingMu.Lock()
		ch, exists := c.pending[frame.Sequence]
		c.pendingMu.Unlock()

		if exists {
			select {
			case ch <- frame:
			default:
			}
		}
	}
}

// ============================================================================
// 编解码
// ============================================================================

func (c *Client) encodePublishPayload(msg *types.Message) []byte {
	// [TopicLen:2] [Topic] [KeyLen:2] [IdempotencyKey] [Payload]
	topicBytes := []byte(msg.TopicName)
	keyBytes := []byte(msg.IdempotencyKey)

	totalLen := 2 + len(topicBytes) + 2 + len(keyBytes) + len(msg.Payload)
	buf := make([]byte, totalLen)

	off := 0
	binary.LittleEndian.PutUint16(buf[off:], uint16(len(topicBytes)))
	off += 2
	copy(buf[off:], topicBytes)
	off += len(topicBytes)

	binary.LittleEndian.PutUint16(buf[off:], uint16(len(keyBytes)))
	off += 2
	copy(buf[off:], keyBytes)
	off += len(keyBytes)

	copy(buf[off:], msg.Payload)

	return buf
}

func (c *Client) encodeSubscribePayload(sub *types.Subscription) []byte {
	return []byte(sub.TopicName)
}

func (c *Client) encodePullPayload(subID string, batchSize int) []byte {
	buf := make([]byte, 2+len(subID)+4)
	binary.LittleEndian.PutUint16(buf, uint16(len(subID)))
	copy(buf[2:], subID)
	binary.LittleEndian.PutUint32(buf[2+len(subID):], uint32(batchSize))
	return buf
}

func (c *Client) decodePullResponse(payload []byte) ([]*types.Message, error) {
	var msgs []*types.Message
	off := 0

	for off < len(payload) {
		if off+4 > len(payload) {
			break
		}
		msgLen := int(binary.LittleEndian.Uint32(payload[off:]))
		off += 4

		if off+msgLen > len(payload) {
			break
		}
		data := payload[off : off+msgLen]
		off += msgLen

		msg := &types.Message{
			Payload:     data,
			PayloadSize: msgLen,
			State:       types.StateCommitted,
		}
		msgs = append(msgs, msg)
	}

	return msgs, nil
}

// ============================================================================
// main - 示例用法
// ============================================================================

func main() {
	fmt.Println("CartMQ Client SDK v0.1.0")
	fmt.Println("Usage: Import github.com/zrurf/cart_mq in your Go application")
	fmt.Println()

	// 示例: 连接并发布消息
	client := NewClient("localhost:9000")
	if err := client.Connect(); err != nil {
		fmt.Printf("Failed to connect: %v\n", err)
		return
	}
	defer client.Close()

	ctx := context.Background()

	// 创建 Topic
	err := client.ExecuteFunnel(ctx, `
		CREATE SCHEMA OrderSchema (
			order_id STRING,
			amount INT,
			region STRING
		);
	`)
	if err != nil {
		fmt.Printf("Create schema failed: %v\n", err)
	}

	err = client.ExecuteFunnel(ctx, `
		CREATE TOPIC orders 
		WITH MODEL = 'Order' 
		SCHEMA = 'OrderSchema'
		INDEXED BY (region, amount);
	`)
	if err != nil {
		fmt.Printf("Create topic failed: %v\n", err)
	}

	// 发布消息
	msg := &types.Message{
		TopicName:      "orders",
		IdempotencyKey: "txn_001",
		Payload:        []byte(`{"order_id":"123","amount":100,"region":"east"}`),
	}
	result, err := client.Publish(ctx, msg)
	if err != nil {
		fmt.Printf("Publish failed: %v\n", err)
	} else {
		fmt.Printf("Published types.Message: ID=%d\n", result.MessageID)
	}

	fmt.Println("Done.")
}
