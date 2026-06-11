// package internal 原语层 - Queue（队列）
// 基于 Sliding Window Segment 的持久化队列
// 支持竞争消费、显式 ACK、段级垃圾回收
package internal

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/zrurf/cart_mq/types"
)

// Queue 队列原语 - Sliding Window Segment 实现
type Queue struct {
	name    string
	manager *storageRef

	// 消费位移
	consumeOff uint64

	// 消息追踪
	messages map[uint64]*QueueMessage

	mu     sync.RWMutex
	cond   *sync.Cond
	closed atomic.Bool
}

// QueueMessage 队列消息
type QueueMessage struct {
	Msg      *types.Message
	Offset   uint64
	Acked    atomic.Bool
	Consumer string
}

// NewQueue 创建队列
func NewQueue(name string) *Queue {
	q := &Queue{
		name:     name,
		messages: make(map[uint64]*QueueMessage),
	}
	q.cond = sync.NewCond(&q.mu)
	return q
}

// Name 返回队列名称
func (q *Queue) Name() string {
	return q.name
}

// Enqueue 入队消息
func (q *Queue) Enqueue(ctx context.Context, msg *types.Message) (uint64, error) {
	if q.closed.Load() {
		return 0, fmt.Errorf("queue %s is closed", q.name)
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	off := uint64(len(q.messages)) + 1
	if msg.ID == 0 {
		msg.ID = off
	}

	qm := &QueueMessage{
		Msg:    msg,
		Offset: off,
	}
	q.messages[off] = qm

	// 通知等待的消费者
	q.cond.Signal()

	return off, nil
}

// Dequeue 出队消息 (竞争消费)
func (q *Queue) Dequeue(ctx context.Context, consumer string) (*types.Message, error) {
	if q.closed.Load() {
		return nil, fmt.Errorf("queue %s is closed", q.name)
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	// 查找第一个未 ACK 且未被消费的消息
	for {
		// 从当前消费位移开始查找
		for off := q.consumeOff + 1; off <= uint64(len(q.messages)); off++ {
			qm, ok := q.messages[off]
			if !ok {
				continue
			}
			if qm.Acked.Load() {
				continue
			}
			if qm.Consumer != "" {
				continue // 已被其他消费者领取，跳过
			}

			qm.Acked.Store(false)
			qm.Consumer = consumer
			return qm.Msg, nil
		}

		// 没有可用消息，等待或返回
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
			return nil, fmt.Errorf("no messages available")
		}
	}
}

// Ack 确认消息
func (q *Queue) Ack(ctx context.Context, msgID uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	qm, ok := q.messages[msgID]
	if !ok {
		return fmt.Errorf("types.Message %d not found", msgID)
	}

	qm.Acked.Store(true)

	// 推进消费位移
	if msgID > q.consumeOff {
		q.consumeOff = msgID
	}

	return nil
}

// PurgeAcked 清理已确认的消息 (段式回收触发)
func (q *Queue) PurgeAcked() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	purged := 0
	for off, qm := range q.messages {
		if qm.Acked.Load() {
			delete(q.messages, off)
			purged++
		}
	}

	return purged
}

// PendingCount 未确认消息数
func (q *Queue) PendingCount() int {
	q.mu.RLock()
	defer q.mu.RUnlock()

	count := 0
	for _, qm := range q.messages {
		if !qm.Acked.Load() {
			count++
		}
	}
	return count
}

// Close 关闭队列
func (q *Queue) Close() error {
	q.closed.Store(true)
	q.cond.Broadcast()
	return nil
}
