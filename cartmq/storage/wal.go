// Package cartmq 存储引擎 - 预写日志 (WAL)
// 两阶段阈值分离式 WAL 协议实现:
// 1. 小消息 (<= 4KB): 完整数据直接写入 WAL
// 2. 大消息 (> 4KB): 元数据意图写入 WAL, Payload 异步写入 Data Segment
// WAL 刷盘成功是持久化的唯一凭证
package storage

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// WAL 记录格式 (二进制)
// ============================================================================
// Record Layout:
// [CRC32:4] [State:1] [Flags:1] [Reserved:2] [Timestamp:8] [TxnIDLen:2] [TxnID:var]
// [TopicLen:2] [Topic:var] [KeyLen:2] [IdempotencyKey:var]
// [PayloadSize:4] [Payload:var]
// ============================================================================

const (
	walRecordHeaderSize = 4 + 1 + 1 + 2 + 8 + 2 // CRC32 + State + Flags + Reserved + Timestamp + TxnIDLen
	walSegmentExt       = ".wal"
	walCheckpointExt    = ".chk"
)

// WAL Flags
const (
	walFlagLarge      byte = 0x01 // 大消息标记
	walFlagTxn        byte = 0x02 // 事务消息
	walFlagIdempotent byte = 0x04 // 带幂等键
)

// WALManager 预写日志管理器
type WALManager struct {
	cfg *types.WALConfig

	mu sync.Mutex

	// 当前写入段
	activeSegment *walSegment
	// 已完成的段列表
	segments []*walSegment

	// Group Commit
	buffer    []byte // 内存缓冲区
	bufferOff int64  // 当前写入位置
	bufferMu  sync.Mutex
	commitCh  chan struct{} // 触发 Group Commit
	closeCh   chan struct{}

	// 回调: WAL 刷盘成功后通知
	callbacks  map[uint64]func(error) // seq -> callback
	callbackMu sync.Mutex

	// 序号
	globalSeq uint64 // 全局序列号

	// 统计
	bytesWritten uint64
	recordsCount uint64
	commitCount  uint64

	running atomic.Bool
	wg      sync.WaitGroup
}

type walSegment struct {
	id      uint64
	file    *os.File
	path    string
	baseOff int64
	size    int64
	written int64
}

// NewWALManager 创建 WAL 管理器
func NewWALManager(cfg *types.WALConfig) (*WALManager, error) {
	if err := os.MkdirAll(cfg.Dir, 0755); err != nil {
		return nil, fmt.Errorf("wal create dir: %w", err)
	}

	w := &WALManager{
		cfg:       cfg,
		buffer:    make([]byte, 0, cfg.SegmentSize),
		commitCh:  make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
		callbacks: make(map[uint64]func(error)),
	}

	// 恢复或创建新的 WAL 段
	if err := w.recoverOrCreate(); err != nil {
		return nil, err
	}

	return w, nil
}

// recoverOrCreate 恢复已有 WAL 或创建新段
func (w *WALManager) recoverOrCreate() error {
	entries, err := os.ReadDir(w.cfg.Dir)
	if err != nil {
		return err
	}

	var walFiles []string
	for _, e := range entries {
		if filepath.Ext(e.Name()) == walSegmentExt {
			walFiles = append(walFiles, e.Name())
		}
	}

	if len(walFiles) > 0 {
		// 恢复最后一个段
		// 简化实现: 创建新段
		return w.rollNewSegment()
	}

	return w.rollNewSegment()
}

// rollNewSegment 切换到新 WAL 段
func (w *WALManager) rollNewSegment() error {
	id := atomic.AddUint64(&w.globalSeq, 0) + 1
	path := filepath.Join(w.cfg.Dir, fmt.Sprintf("%020d%s", id, walSegmentExt))

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("wal create segment: %w", err)
	}

	seg := &walSegment{
		id:   id,
		file: file,
		path: path,
		size: w.cfg.SegmentSize,
	}

	w.mu.Lock()
	if w.activeSegment != nil {
		w.activeSegment.file.Close()
		w.segments = append(w.segments, w.activeSegment)
	}
	w.activeSegment = seg
	w.bufferOff = 0
	w.buffer = w.buffer[:0]
	w.mu.Unlock()

	return nil
}

// Start 启动 WAL 后台协程
func (w *WALManager) Start(ctx context.Context) error {
	if !w.running.CompareAndSwap(false, true) {
		return nil
	}

	w.wg.Add(1)
	go w.groupCommitLoop(ctx)
	return nil
}

// Stop 停止 WAL
func (w *WALManager) Stop() error {
	w.running.Store(false)
	close(w.closeCh)
	w.wg.Wait()

	w.mu.Lock()
	defer w.mu.Unlock()

	// 最后一次刷盘
	w.flushBuffer()

	if w.activeSegment != nil {
		w.activeSegment.file.Close()
	}
	return nil
}

// ============================================================================
// 写入路径
// ============================================================================

// Append 追加一条记录到 WAL
// 返回序列号和可能的错误
func (w *WALManager) Append(msg *types.Message) (uint64, error) {
	return w.AppendWithCallback(msg, nil)
}

// AppendWithCallback 追加记录并在刷盘成功后回调
func (w *WALManager) AppendWithCallback(msg *types.Message, callback func(error)) (uint64, error) {
	w.bufferMu.Lock()
	defer w.bufferMu.Unlock()

	seq := atomic.AddUint64(&w.globalSeq, 1)

	// 编码记录
	record := w.encodeRecord(msg)
	if int64(len(record))+w.bufferOff > w.cfg.SegmentSize {
		// 需要切换段
		// 先刷盘当前缓冲区，再切段
		w.bufferMu.Unlock()
		if err := w.Commit(); err != nil {
			w.bufferMu.Lock()
			return 0, fmt.Errorf("wal commit before roll: %w", err)
		}
		w.bufferMu.Lock()

		if err := w.rollNewSegment(); err != nil {
			return 0, fmt.Errorf("wal roll segment: %w", err)
		}
	}

	// 追加到内存缓冲区
	w.buffer = append(w.buffer, record...)
	w.bufferOff += int64(len(record))
	msg.State = types.StatePrepared

	// 注册回调
	if callback != nil {
		w.callbackMu.Lock()
		w.callbacks[seq] = callback
		w.callbackMu.Unlock()
	}

	atomic.AddUint64(&w.recordsCount, 1)
	atomic.AddUint64(&w.bytesWritten, uint64(len(record)))

	// 非阻塞触发 Group Commit
	select {
	case w.commitCh <- struct{}{}:
	default:
	}

	return seq, nil
}

// encodeRecord 将 types.Message 编码为 WAL 二进制记录
func (w *WALManager) encodeRecord(msg *types.Message) []byte {
	// 估算大小
	estSize := walRecordHeaderSize +
		2 + len(msg.TopicName) +
		2 + len(msg.IdempotencyKey) +
		len(msg.Payload) + 4

	buf := make([]byte, 0, estSize)

	// 预留 CRC32 位置
	buf = append(buf, 0, 0, 0, 0)

	// State
	buf = append(buf, byte(msg.State))

	// Flags
	var flags byte
	if msg.IsLarge() {
		flags |= walFlagLarge
	}
	if msg.TxnID != "" {
		flags |= walFlagTxn
	}
	if msg.IdempotencyKey != "" {
		flags |= walFlagIdempotent
	}
	buf = append(buf, flags)

	// Reserved
	buf = append(buf, 0, 0)

	// Timestamp
	ts := make([]byte, 8)
	binary.LittleEndian.PutUint64(ts, uint64(msg.Timestamp.UnixNano()))
	buf = append(buf, ts...)

	// TxnID
	txnLen := make([]byte, 2)
	binary.LittleEndian.PutUint16(txnLen, uint16(len(msg.TxnID)))
	buf = append(buf, txnLen...)
	buf = append(buf, msg.TxnID...)

	// TopicName
	topicLen := make([]byte, 2)
	binary.LittleEndian.PutUint16(topicLen, uint16(len(msg.TopicName)))
	buf = append(buf, topicLen...)
	buf = append(buf, msg.TopicName...)

	// IdempotencyKey
	keyLen := make([]byte, 2)
	binary.LittleEndian.PutUint16(keyLen, uint16(len(msg.IdempotencyKey)))
	buf = append(buf, keyLen...)
	buf = append(buf, msg.IdempotencyKey...)

	// Payload
	plen := make([]byte, 4)
	binary.LittleEndian.PutUint32(plen, uint32(len(msg.Payload)))
	buf = append(buf, plen...)
	buf = append(buf, msg.Payload...)

	// 计算并写入 CRC32
	crc := types.CRC32Checksum(buf[4:])
	binary.LittleEndian.PutUint32(buf[:4], crc)

	return buf
}

// ============================================================================
// Group Commit
// ============================================================================

func (w *WALManager) groupCommitLoop(ctx context.Context) {
	defer w.wg.Done()

	ticker := time.NewTicker(w.cfg.GroupCommitInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.closeCh:
			return
		case <-ctx.Done():
			return
		case <-w.commitCh:
			w.Commit()
		case <-ticker.C:
			w.Commit()
		}
	}
}

// Commit 执行 Group Commit，将缓冲区刷盘
func (w *WALManager) Commit() error {
	w.bufferMu.Lock()
	if len(w.buffer) == 0 {
		w.bufferMu.Unlock()
		return nil
	}

	// 拷贝缓冲区，快速释放锁
	data := make([]byte, len(w.buffer))
	copy(data, w.buffer)

	// 收集回调
	w.callbackMu.Lock()
	callbacks := make(map[uint64]func(error), len(w.callbacks))
	for k, v := range w.callbacks {
		callbacks[k] = v
	}
	w.callbacks = make(map[uint64]func(error))
	w.callbackMu.Unlock()

	// 清空缓冲区
	w.buffer = w.buffer[:0]
	w.bufferOff = 0
	w.bufferMu.Unlock()

	// 写入文件
	w.mu.Lock()
	seg := w.activeSegment
	w.mu.Unlock()

	if seg == nil {
		for _, cb := range callbacks {
			cb(fmt.Errorf("no active WAL segment"))
		}
		return fmt.Errorf("no active WAL segment")
	}

	n, err := seg.file.Write(data)
	if err != nil {
		for _, cb := range callbacks {
			cb(fmt.Errorf("WAL write error: %w", err))
		}
		return fmt.Errorf("WAL write: %w", err)
	}
	seg.written += int64(n)

	// fsync 刷盘
	if err := seg.file.Sync(); err != nil {
		for _, cb := range callbacks {
			cb(fmt.Errorf("WAL fsync error: %w", err))
		}
		return fmt.Errorf("WAL fsync: %w", err)
	}

	atomic.AddUint64(&w.commitCount, 1)

	// 通知所有回调 - 刷盘成功
	for _, cb := range callbacks {
		cb(nil)
	}

	return nil
}

// flushBuffer 内部刷盘 (不加锁)
func (w *WALManager) flushBuffer() {
	if len(w.buffer) == 0 || w.activeSegment == nil {
		return
	}
	w.activeSegment.file.Write(w.buffer)
	w.activeSegment.file.Sync()
	w.buffer = w.buffer[:0]
	w.bufferOff = 0
}

// ============================================================================
// 崩溃恢复
// ============================================================================

// Recover 从 WAL 恢复
// 返回需要重放的消息列表
func (w *WALManager) Recover() ([]*types.Message, error) {
	// 简化实现: 扫描所有 WAL 段，解析 Committed 记录
	var messages []*types.Message

	entries, err := os.ReadDir(w.cfg.Dir)
	if err != nil {
		return nil, err
	}

	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != walSegmentExt {
			continue
		}

		path := filepath.Join(w.cfg.Dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}

		msgs := w.parseWALData(data)
		messages = append(messages, msgs...)
	}

	return messages, nil
}

// parseWALData 解析 WAL 文件数据
func (w *WALManager) parseWALData(data []byte) []*types.Message {
	var messages []*types.Message
	off := 0

	for off+walRecordHeaderSize <= len(data) {
		if off+4 > len(data) {
			break
		}

		crc := binary.LittleEndian.Uint32(data[off:])
		off += 4

		if off+6 > len(data) {
			break
		}
		state := types.RecordState(data[off])
		flags := data[off+1]
		off += 4 // state + flags + reserved

		if off+8 > len(data) {
			break
		}
		ts := time.Unix(0, int64(binary.LittleEndian.Uint64(data[off:])))
		off += 8

		if off+2 > len(data) {
			break
		}
		txnLen := int(binary.LittleEndian.Uint16(data[off:]))
		off += 2
		var txnID string
		if txnLen > 0 && off+txnLen <= len(data) {
			txnID = string(data[off : off+txnLen])
			off += txnLen
		}

		if off+2 > len(data) {
			break
		}
		topicLen := int(binary.LittleEndian.Uint16(data[off:]))
		off += 2
		if topicLen <= 0 || off+topicLen > len(data) {
			break
		}
		topicName := string(data[off : off+topicLen])
		off += topicLen

		if off+2 > len(data) {
			break
		}
		keyLen := int(binary.LittleEndian.Uint16(data[off:]))
		off += 2
		var idempotencyKey string
		if keyLen > 0 && off+keyLen <= len(data) {
			idempotencyKey = string(data[off : off+keyLen])
			off += keyLen
		}

		if off+4 > len(data) {
			break
		}
		payloadLen := int(binary.LittleEndian.Uint32(data[off:]))
		off += 4
		var payload []byte
		if payloadLen > 0 && off+payloadLen <= len(data) {
			payload = make([]byte, payloadLen)
			copy(payload, data[off:off+payloadLen])
			off += payloadLen
		}

		_ = crc // CRC 校验可以后续添加

		msg := &types.Message{
			TopicName:      topicName,
			Timestamp:      ts,
			IdempotencyKey: idempotencyKey,
			TxnID:          txnID,
			Payload:        payload,
			PayloadSize:    payloadLen,
			State:          state,
		}

		if flags&walFlagLarge != 0 {
			msg.PayloadSize = 4*1024 + 1 // 标记为大消息
		}

		messages = append(messages, msg)
	}

	return messages
}

// ============================================================================
// 统计信息
// ============================================================================

func (w *WALManager) Stats() WALStats {
	return WALStats{
		BytesWritten: atomic.LoadUint64(&w.bytesWritten),
		RecordsCount: atomic.LoadUint64(&w.recordsCount),
		CommitCount:  atomic.LoadUint64(&w.commitCount),
		GlobalSeq:    atomic.LoadUint64(&w.globalSeq),
		BufferLen:    int(w.bufferOff),
	}
}

// WALStats WAL 统计信息
type WALStats struct {
	BytesWritten uint64
	RecordsCount uint64
	CommitCount  uint64
	GlobalSeq    uint64
	BufferLen    int
}
