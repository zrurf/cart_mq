// Package types 提供 CartMQ 核心共享类型
// 被根包和子包共同引用，避免循环导入
package types

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ============================================================================
// 错误定义 (共享错误变量)
// ============================================================================

var (
	ErrTopicNotFound       = errors.New("topic not found")
	ErrTopicAlreadyExists  = errors.New("topic already exists")
	ErrSchemaNotFound      = errors.New("schema not found")
	ErrSchemaAlreadyExists = errors.New("schema already exists")
	ErrInvalidModel        = errors.New("invalid model type")
	ErrInvalidPrimitive    = errors.New("invalid primitive type")
	ErrMessageTooLarge     = errors.New("message exceeds maximum size")
	ErrWALCorrupted        = errors.New("WAL corrupted")
	ErrSegmentCorrupted    = errors.New("data segment corrupted")
	ErrBackpressureActive  = errors.New("backpressure active, write rejected")
	ErrDedupOverloaded     = errors.New("dedup table overloaded, fallback to disk")
	ErrCursorNotFound      = errors.New("cursor not found")
	ErrSubscriptionExists  = errors.New("subscription already exists")
	ErrSubscriptionNotFound = errors.New("subscription not found")
	ErrPipelineNotFound    = errors.New("pipeline not found")
	ErrWasmRuntimeError    = errors.New("WASM runtime error")
	ErrTimeout             = errors.New("operation timed out")
	ErrConnectionClosed    = errors.New("connection closed")
	ErrShuttingDown        = errors.New("broker is shutting down")
	ErrNotLeader           = errors.New("not the leader")
)

// ============================================================================
// 原语层 - 底层存储策略
// ============================================================================

// Primitive 底层存储原语类型
type Primitive int

const (
	PrimitiveStream           Primitive = iota // 只追加日志
	PrimitiveQueue                             // Sliding Window 段式队列
	PrimitiveRefCountedStream                  // 引用计数 Stream
)

func (p Primitive) String() string {
	switch p {
	case PrimitiveStream:
		return "Stream"
	case PrimitiveQueue:
		return "Queue"
	case PrimitiveRefCountedStream:
		return "RefCountedStream"
	default:
		return "Unknown"
	}
}

// ============================================================================
// 模型层 - 高层业务语义
// ============================================================================

// Model 业务模型类型
type Model int

const (
	ModelLog       Model = iota // 广播追加日志 (IoT 遥测)
	ModelBroadcast              // 广播无状态推送
	ModelOrder                  // 竞争消费队列 (强幂等)
	ModelMailbox                // 独立游标拉取 (引用计数)
	ModelRequest                // RPC 请求/应答 (双向 ACK + 超时)
)

func (m Model) String() string {
	switch m {
	case ModelLog:
		return "Log"
	case ModelBroadcast:
		return "Broadcast"
	case ModelOrder:
		return "Order"
	case ModelMailbox:
		return "Mailbox"
	case ModelRequest:
		return "Request"
	default:
		return "Unknown"
	}
}

// PrimitiveFor 返回模型对应的底层原语
func (m Model) PrimitiveFor() Primitive {
	switch m {
	case ModelLog, ModelBroadcast:
		return PrimitiveStream
	case ModelOrder, ModelRequest:
		return PrimitiveQueue
	case ModelMailbox:
		return PrimitiveRefCountedStream
	default:
		return PrimitiveStream
	}
}

// ============================================================================
// 字段类型
// ============================================================================

// FieldType 字段类型
type FieldType int

const (
	FieldString FieldType = iota
	FieldInt
	FieldFloat
	FieldBool
)

// FieldRef 字段引用 (定长索引头部的偏移量)
type FieldRef struct {
	Name   string
	Offset int
	Len    int
	Type   FieldType
}

// ============================================================================
// 过滤表达式
// ============================================================================

// FilterExpr 过滤表达式 (编译后的执行计划)
type FilterExpr struct {
	Raw       string
	Compiled  []byte
	FieldRefs []FieldRef
}

// FilterExprNode 过滤表达式 AST 节点
type FilterExprNode struct {
	Left    *FilterExprNode
	Right   *FilterExprNode
	Op      string // AND, OR, =, >, <, !=, startswith
	Ident   string // 字段名
	Literal string // 字面值
}

// String 返回 FilterExprNode 的字符串表示
func (n *FilterExprNode) String() string {
	if n == nil {
		return ""
	}
	if n.Literal != "" && n.Ident != "" {
		return fmt.Sprintf("%s %s %s", n.Ident, n.Op, n.Literal)
	}
	if n.Literal != "" {
		return n.Literal
	}
	if n.Ident != "" {
		return n.Ident
	}
	if n.Op != "" {
		if n.Left != nil && n.Right != nil {
			return fmt.Sprintf("(%s %s %s)", n.Left.String(), n.Op, n.Right.String())
		}
		return n.Op
	}
	return "?"
}

// ============================================================================
// 管线
// ============================================================================

// Pipeline Funnel 管线
type Pipeline struct {
	Name  string
	Topic string
	Steps []PipelineStep
}

// PipelineStep 管线步骤
type PipelineStep struct {
	Type      PipelineStepType
	Filter    *FilterExpr
	WasmFile  string
	RouteExpr string
}

// PipelineStepType 管线步骤类型
type PipelineStepType int

const (
	StepPreFilter PipelineStepType = iota
	StepTransform
	StepPostRoute
)

// ============================================================================
// 订阅与消费
// ============================================================================

// Subscription 订阅描述
type Subscription struct {
	ID        string
	TopicName string
	Filter    *FilterExpr
	Cursor    *Cursor
	CreatedAt time.Time
	Metadata  map[string]string
}

// Cursor 消费游标
type Cursor struct {
	ID           string
	TopicName    string
	SegmentID    uint64
	Offset       uint64
	GlobalOff    uint64
	UpdatedAt    time.Time
	IsCold       bool
	SubscriberID string
}

// ============================================================================
// Topic 定义
// ============================================================================

// Topic 主题定义
type Topic struct {
	Name      string
	Model     Model
	Schema    *Schema
	IndexedBy []string
	CreatedAt time.Time
	Metadata  map[string]string
	Pipelines []*Pipeline
}

// Schema 消息 Schema
type Schema struct {
	Name   string
	Fields []SchemaField
}

// SchemaField Schema 字段
type SchemaField struct {
	Name string
	Type FieldType
}

// ============================================================================
// 发布/订阅接口
// ============================================================================

// Publisher 发布接口
type Publisher interface {
	Publish(ctx context.Context, msg *Message) (*PublishResult, error)
}

// Subscriber 订阅接口
type Subscriber interface {
	Subscribe(ctx context.Context, sub *Subscription) error
	Unsubscribe(ctx context.Context, subID string) error
	Pull(ctx context.Context, subID string, batchSize int) ([]*Message, error)
	Ack(ctx context.Context, subID string, msgID uint64) error
}

// PublishResult 发布结果
type PublishResult struct {
	MessageID uint64
	Success   bool
	Error     error
}

// ============================================================================
// 消息结构
// ============================================================================

// RecordState 记录状态
type RecordState int

const (
	StatePrepared RecordState = iota
	StateCommitted
	StateAborted
)

func (s RecordState) String() string {
	switch s {
	case StatePrepared:
		return "Prepared"
	case StateCommitted:
		return "Committed"
	case StateAborted:
		return "Aborted"
	default:
		return "Unknown"
	}
}

// Message 消息结构体
type Message struct {
	ID             uint64
	TopicName      string
	Timestamp      time.Time
	IdempotencyKey string
	RouteKey       string
	IndexHeader    []byte
	Payload        []byte
	Envelope       []byte
	PayloadSize    int
	State          RecordState
	DeliverAfter   time.Duration
	DeliverAt      time.Time
	TxnID          string
	CorrelationID  string
	ReplyTopic     string
}

// IsLarge 判断是否为大消息 (> 4KB)
func (m *Message) IsLarge() bool {
	return m.PayloadSize > 4*1024
}

// ============================================================================
// 配置类型
// ============================================================================

// WALConfig WAL 配置
type WALConfig struct {
	Dir                 string
	SegmentSize         int64
	GroupCommitInterval time.Duration
	GroupCommitBatch    int64
	SyncMode            string
	SmallMsgThreshold   int
}

// SegmentConfig Data Segment 配置
type SegmentConfig struct {
	Dir                string
	SegmentSize        int64
	HotRetention       time.Duration
	WarmRetention      time.Duration
	ColdRetention      time.Duration
	HighWatermarkBytes int64
	LowWatermarkBytes  int64
	MaxSegmentCount    int
}

// WASMConfig WASM 配置
type WASMConfig struct {
	Dir           string
	BatchSize     int
	BatchWindowMs int
	MaxMemoryMB   int
}

// DedupConfig 去重配置
type DedupConfig struct {
	Dir            string
	ShardCount     int
	InitialSizeMB  int
	LoadFactor     float64
	WindowSize     int64
	WindowDuration time.Duration
	FallbackDBPath string
}

// SchedulerConfig 调度器配置
type SchedulerConfig struct {
	TWheelTickMs     int
	TWheelSlotsL1    int
	TWheelSlotsL2    int
	TWheelSlotsL3    int
	SnapshotDir      string
	SnapshotInterval time.Duration
}

// MailboxConfig Mailbox 配置
type MailboxConfig struct {
	ColdCursorThreshold time.Duration
	CursorStorePath     string
}

// ============================================================================
// 模型实现接口
// ============================================================================

// ModelImpl 模型实现接口
type ModelImpl interface {
	Publisher
	Subscriber
	Close() error
}

// ============================================================================
// 其他类型
// ============================================================================

// ReplyPoolEntry 应答池条目
type ReplyPoolEntry struct {
	CorrelationID string
	ReplyQueueID  int
	Timeout       time.Duration
	CreatedAt     time.Time
}

// DeadLetter 死信消息
type DeadLetter struct {
	OriginalMsg *Message
	Reason      string
	RetryCount  int
	MovedAt     time.Time
}

// ============================================================================
// 工具函数
// ============================================================================

// CRC32Checksum 计算 CRC32 校验和 (IEEE 802.3)
func CRC32Checksum(data []byte) uint32 {
	var crc uint32 = 0xFFFFFFFF
	for _, b := range data {
		crc ^= uint32(b)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xEDB88320
			} else {
				crc >>= 1
			}
		}
	}
	return ^crc
}
