package cartmq

import (
	"errors"
	"fmt"
)

// 错误码定义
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

// CartMQError 带上下文的错误
type CartMQError struct {
	Op      string // 操作名
	Subject string // 操作对象
	Err     error  // 原始错误
}

func (e *CartMQError) Error() string {
	if e.Subject != "" {
		return fmt.Sprintf("cartmq: %s %s: %v", e.Op, e.Subject, e.Err)
	}
	return fmt.Sprintf("cartmq: %s: %v", e.Op, e.Err)
}

func (e *CartMQError) Unwrap() error {
	return e.Err
}

// NewError 创建带上下文的错误
func NewError(op, subject string, err error) error {
	return &CartMQError{Op: op, Subject: subject, Err: err}
}