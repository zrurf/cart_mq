// package internal 原语层 - RefCountedStream（引用计数据流）
// 基于游标引用计数的 Stream 变体
// Segment 的生命周期由绑定其上的所有独立游标共同决定
package internal

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/zrurf/cart_mq/types"
)

// RefCountedStream 引用计数据流
type RefCountedStream struct {
	name    string
	manager *storageRef

	// 消息
	messages []*RefCountedMessage
	segments []*RCSegment

	mu     sync.RWMutex
	cond   *sync.Cond
	closed atomic.Bool
}

// RefCountedMessage 引用计数消息
type RefCountedMessage struct {
	Msg       *types.Message
	SegmentID int
	Offset    uint64
}

// RCSegment 引用计数段
type RCSegment struct {
	ID       int
	Messages []*RefCountedMessage
	RefCount int32             // 绑定此段的游标数
	Cursors  map[string]uint64 // 游标 ID -> 消费进度
}

// NewRefCountedStream 创建引用计数据流
func NewRefCountedStream(name string) *RefCountedStream {
	rc := &RefCountedStream{
		name:     name,
		messages: make([]*RefCountedMessage, 0),
		segments: make([]*RCSegment, 0),
	}
	rc.cond = sync.NewCond(&rc.mu)
	return rc
}

// Name 返回流名称
func (rc *RefCountedStream) Name() string {
	return rc.name
}

// Append 追加消息
func (rc *RefCountedStream) Append(ctx context.Context, msg *types.Message) (uint64, error) {
	if rc.closed.Load() {
		return 0, fmt.Errorf("refcounted stream %s is closed", rc.name)
	}

	rc.mu.Lock()
	defer rc.mu.Unlock()

	off := uint64(len(rc.messages)) + 1
	msg.ID = off

	rcm := &RefCountedMessage{
		Msg:    msg,
		Offset: off,
	}

	// 分配段
	segID := rc.currentSegmentID()
	if len(rc.segments) == 0 || rc.segments[segID] == nil || len(rc.segments[segID].Messages) >= 1000 {
		seg := &RCSegment{
			ID:      len(rc.segments),
			Cursors: make(map[string]uint64),
		}
		rc.segments = append(rc.segments, seg)
		segID = seg.ID
	}

	rcm.SegmentID = segID
	rc.segments[segID].Messages = append(rc.segments[segID].Messages, rcm)
	rc.messages = append(rc.messages, rcm)

	rc.cond.Signal()
	return off, nil
}

func (rc *RefCountedStream) currentSegmentID() int {
	if len(rc.segments) == 0 {
		return -1
	}
	return len(rc.segments) - 1
}

// CreateCursor 创建独立游标
func (rc *RefCountedStream) CreateCursor(cursorID string) error {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	// 新游标绑定所有段
	for _, seg := range rc.segments {
		if _, exists := seg.Cursors[cursorID]; !exists {
			seg.Cursors[cursorID] = 0
			atomic.AddInt32(&seg.RefCount, 1)
		}
	}

	return nil
}

// Pull 从指定游标拉取消息
func (rc *RefCountedStream) Pull(ctx context.Context, cursorID string, batchSize int) ([]*types.Message, error) {
	rc.mu.RLock()
	defer rc.mu.RUnlock()

	var msgs []*types.Message

	// 查找游标的消费进度
	progress := rc.getCursorProgress(cursorID)

	for i := int(progress); i < len(rc.messages) && len(msgs) < batchSize; i++ {
		msgs = append(msgs, rc.messages[i].Msg)
	}

	return msgs, nil
}

// Ack 游标确认消费
func (rc *RefCountedStream) Ack(ctx context.Context, cursorID string, msgID uint64) error {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	// 更新游标进度
	rc.updateCursorProgress(cursorID, msgID)

	return nil
}

func (rc *RefCountedStream) getCursorProgress(cursorID string) uint64 {
	for _, seg := range rc.segments {
		if progress, exists := seg.Cursors[cursorID]; exists {
			return progress
		}
	}
	return 0
}

func (rc *RefCountedStream) updateCursorProgress(cursorID string, msgID uint64) {
	for _, seg := range rc.segments {
		if progress, exists := seg.Cursors[cursorID]; exists {
			if msgID > progress {
				seg.Cursors[cursorID] = msgID
			}

			// Check if cursor has consumed all messages in this segment
			if seg.Messages != nil && msgID >= seg.Messages[len(seg.Messages)-1].Offset {
				atomic.AddInt32(&seg.RefCount, -1)
				delete(seg.Cursors, cursorID)
			}
			return
		}
	}
}

// CollectGarbage 回收引用计数归零的段
func (rc *RefCountedStream) CollectGarbage() int {
	rc.mu.Lock()
	defer rc.mu.Unlock()

	recycled := 0
	var active []*RCSegment

	for _, seg := range rc.segments {
		if atomic.LoadInt32(&seg.RefCount) <= 0 {
			recycled++
		} else {
			active = append(active, seg)
		}
	}

	rc.segments = active
	return recycled
}

// Close 关闭
func (rc *RefCountedStream) Close() error {
	rc.closed.Store(true)
	rc.cond.Broadcast()
	return nil
}
