// package internal 原语层 - Stream（流）
// 只追加的持久化日志，按 Offset/Timestamp 索引
package internal

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/zrurf/cart_mq/types"
)

// Stream 流原语 - 只追加持久化日志
type Stream struct {
	name    string
	manager *storageRef

	// 全局偏移 (单调递增)
	globalOff uint64

	// 写入锁
	mu sync.Mutex

	closed atomic.Bool
}

// storageRef 存储引擎引用 (避免循环依赖)
type storageRef struct {
	wal interface {
		Append(*types.Message) (uint64, error)
	}
	segmentManager interface {
		BuildFromWAL(string, *types.Message) (uint64, error)
	}
}

// NewStream 创建新的 Stream
func NewStream(name string) *Stream {
	return &Stream{
		name: name,
	}
}

// Name 返回流名称
func (s *Stream) Name() string {
	return s.name
}

// Append 追加消息到流
func (s *Stream) Append(ctx context.Context, msg *types.Message) (uint64, error) {
	if s.closed.Load() {
		return 0, fmt.Errorf("stream %s is closed", s.name)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// 分配全局偏移
	off := atomic.AddUint64(&s.globalOff, 1)
	if msg.ID == 0 {
		msg.ID = off
	}
	msg.TopicName = s.name

	return off, nil
}

// GetOffset 获取当前全局偏移
func (s *Stream) GetOffset() uint64 {
	return atomic.LoadUint64(&s.globalOff)
}

// Close 关闭流
func (s *Stream) Close() error {
	s.closed.Store(true)
	return nil
}
