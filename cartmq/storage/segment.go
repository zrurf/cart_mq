// Package cartmq 存储引擎 - 数据段管理器
// 负责不可变数据段的管理、mmap 读取、冷热温分层存储
package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Data Segment 格式
// ============================================================================
// Segment 文件布局:
// [Header:64] [Index Entries] [Messages]
//
// Header:
// [Magic:4] [Version:2] [Flags:2] [CreatedAt:8] [ClosedAt:8] [IndexOff:8] [IndexCount:4] [CRC32:4] [Reserved:24]
//
// Index Entry:
// [MsgID:8] [Offset:8] [Size:4] [Flags:1] [State:1] [Reserved:2] [KeyHash:8]
//
// types.Message:
// [RecordSize:4] [WAL record data]
// ============================================================================

const (
	dataSegmentExt        = ".seg"
	dataSegmentMagic      = 0x43534547 // "CSEG" = CartMQ Data Segment
	dataSegmentVersion    = 1
	dataSegmentHeaderSize = 64

	// Segment 状态
	segStatusActive   = 0 // 当前写入中
	segStatusSealed   = 1 // 已密封，只读
	segStatusArchived = 2 // 已归档压缩
)

// Tier 存储层级
type Tier int

const (
	TierHot  Tier = iota // 活跃段，常驻 mmap
	TierWarm             // 只读段，依靠 OS Page Cache
	TierCold             // 归档段，zstd 压缩
)

func (t Tier) String() string {
	switch t {
	case TierHot:
		return "Hot"
	case TierWarm:
		return "Warm"
	case TierCold:
		return "Cold"
	default:
		return "Unknown"
	}
}

// ============================================================================
// Segment 结构
// ============================================================================

// Segment 数据段
type Segment struct {
	id    uint64
	topic string
	path  string
	file  *os.File
	mmap  *MmapFile

	// 元数据
	createdAt time.Time
	closedAt  time.Time
	tier      Tier
	status    int32

	// 索引
	indexOff int64
	indexCnt int32

	// 写入位置
	writeOff int64

	// 引用计数 (Mailbox)
	refCount int32

	// ACK 追踪 (Queue)
	ackCount  int64
	totalMsgs int64

	mu sync.RWMutex
}

// SegmentIndex 段索引条目
type SegmentIndex struct {
	MsgID   uint64
	Offset  uint64
	Size    uint32
	Flags   byte
	State   byte
	KeyHash uint64
}

// ============================================================================
// Segment Manager
// ============================================================================

// SegmentManager 数据段管理器
type SegmentManager struct {
	cfg *types.SegmentConfig

	mu sync.RWMutex

	// Topic -> 段列表
	topicSegments map[string][]*Segment

	// 活跃段 (热数据)
	activeSegments map[string]*Segment

	// 后台管理
	closeCh chan struct{}
	wg      sync.WaitGroup
	running atomic.Bool
}

// NewSegmentManager 创建段管理器
func NewSegmentManager(cfg *types.SegmentConfig) (*SegmentManager, error) {
	if err := os.MkdirAll(cfg.Dir, 0755); err != nil {
		return nil, fmt.Errorf("segment create dir: %w", err)
	}

	sm := &SegmentManager{
		cfg:            cfg,
		topicSegments:  make(map[string][]*Segment),
		activeSegments: make(map[string]*Segment),
		closeCh:        make(chan struct{}),
	}

	return sm, nil
}

// Start 启动后台管理协程
func (sm *SegmentManager) Start(ctx context.Context) error {
	if !sm.running.CompareAndSwap(false, true) {
		return nil
	}

	sm.wg.Add(2)
	go sm.tierManagerLoop(ctx)
	go sm.segmentGCLoop(ctx)
	return nil
}

// Stop 停止段管理器
func (sm *SegmentManager) Stop() error {
	sm.running.Store(false)
	close(sm.closeCh)
	sm.wg.Wait()

	sm.mu.Lock()
	defer sm.mu.Unlock()

	for _, seg := range sm.activeSegments {
		seg.Close()
	}
	for _, segs := range sm.topicSegments {
		for _, seg := range segs {
			seg.Close()
		}
	}
	return nil
}

// ============================================================================
// 写入路径
// ============================================================================

// BuildFromWAL 从 WAL 记录构建 Data Segment
func (sm *SegmentManager) BuildFromWAL(topic string, msg *types.Message) (uint64, error) {
	if !sm.running.Load() {
		return 0, fmt.Errorf("segment manager stopped")
	}

	sm.mu.Lock()
	seg := sm.activeSegments[topic]
	if seg == nil {
		var err error
		seg, err = sm.createSegment(topic)
		if err != nil {
			sm.mu.Unlock()
			return 0, err
		}
		sm.activeSegments[topic] = seg
	}
	sm.mu.Unlock()

	return seg.appendMessage(msg)
}

// createSegment 创建新段
func (sm *SegmentManager) createSegment(topic string) (*Segment, error) {
	id := uint64(time.Now().UnixNano())
	path := filepath.Join(sm.cfg.Dir, fmt.Sprintf("%s_%020d%s", topic, id, dataSegmentExt))

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0644)
	if err != nil {
		return nil, fmt.Errorf("create segment file: %w", err)
	}

	// 预分配
	if err := file.Truncate(sm.cfg.SegmentSize); err != nil {
		file.Close()
		os.Remove(path)
		return nil, fmt.Errorf("truncate segment: %w", err)
	}

	mmap, err := OpenMmap(path, os.O_RDWR, 0)
	if err != nil {
		file.Close()
		os.Remove(path)
		return nil, fmt.Errorf("mmap segment: %w", err)
	}

	seg := &Segment{
		id:        id,
		topic:     topic,
		path:      path,
		file:      file,
		mmap:      mmap,
		createdAt: time.Now(),
		tier:      TierHot,
		writeOff:  dataSegmentHeaderSize, // 跳过头部
	}

	// 写入头部
	seg.writeHeader()

	return seg, nil
}

// writeHeader 写入段头部
func (seg *Segment) writeHeader() {
	data := seg.mmap.Data()
	binary.LittleEndian.PutUint32(data[0:4], dataSegmentMagic)
	binary.LittleEndian.PutUint16(data[4:6], dataSegmentVersion)
	// Flags
	// CreatedAt
	binary.LittleEndian.PutUint64(data[8:16], uint64(seg.createdAt.UnixNano()))
	// IndexOff 稍后更新
	// IndexCount 稍后更新
}

// appendMessage 向段追加消息 (零拷贝写入 mmap)
func (seg *Segment) appendMessage(msg *types.Message) (uint64, error) {
	seg.mu.Lock()

	if seg.status != 0 {
		seg.mu.Unlock()
		return 0, fmt.Errorf("segment not active")
	}
	if seg.mmap == nil {
		seg.mu.Unlock()
		return 0, fmt.Errorf("segment closed: mmap released")
	}
	// Windows 回退一致性校验
	if seg.mmap.Len() > 0 && len(seg.mmap.Data()) == 0 {
		seg.mu.Unlock()
		return 0, fmt.Errorf("mmap inconsistency: len=%d, data_len=%d", seg.mmap.Len(), len(seg.mmap.Data()))
	}

	// 编码消息
	record := seg.encodeMessageRecord(msg)
	recordSize := uint32(len(record))

	totalSize := 4 + len(record) // RecordSize + record

	if seg.writeOff+int64(totalSize) > seg.mmap.Len()-1024 {
		seg.mu.Unlock()
		return 0, fmt.Errorf("segment full")
	}

	off := seg.writeOff
	data := seg.mmap.Data()

	// 写入 RecordSize
	binary.LittleEndian.PutUint32(data[off:], recordSize)
	// 写入 record
	copy(data[off+4:], record)

	msgID := msg.ID
	if msgID == 0 {
		msgID = uint64(time.Now().UnixNano())
	}

	seg.writeOff += int64(totalSize)

	// 更新索引
	seg.addIndex(msgID, uint64(off), recordSize, 0, byte(msg.State))

	atomic.AddInt64(&seg.totalMsgs, 1)

	seg.mu.Unlock()

	return msgID, nil
}

// encodeMessageRecord 将消息编码为段内记录
func (seg *Segment) encodeMessageRecord(msg *types.Message) []byte {
	var buf bytes.Buffer

	// 简化格式: Topic + Timestamp + Payload
	topicBytes := []byte(msg.TopicName)
	topicLen := make([]byte, 2)
	binary.LittleEndian.PutUint16(topicLen, uint16(len(topicBytes)))
	buf.Write(topicLen)
	buf.Write(topicBytes)

	ts := make([]byte, 8)
	binary.LittleEndian.PutUint64(ts, uint64(msg.Timestamp.UnixNano()))
	buf.Write(ts)

	payloadLen := make([]byte, 4)
	binary.LittleEndian.PutUint32(payloadLen, uint32(len(msg.Payload)))
	buf.Write(payloadLen)
	buf.Write(msg.Payload)

	if len(msg.Envelope) > 0 {
		envLen := make([]byte, 4)
		binary.LittleEndian.PutUint32(envLen, uint32(len(msg.Envelope)))
		buf.Write(envLen)
		buf.Write(msg.Envelope)
	}

	if len(msg.IdempotencyKey) > 0 {
		keyBytes := []byte(msg.IdempotencyKey)
		keyLen := make([]byte, 2)
		binary.LittleEndian.PutUint16(keyLen, uint16(len(keyBytes)))
		buf.Write(keyLen)
		buf.Write(keyBytes)
	}

	return buf.Bytes()
}

func (seg *Segment) addIndex(msgID, offset uint64, size uint32, flags, state byte) {
	idx := SegmentIndex{
		MsgID:   msgID,
		Offset:  offset,
		Size:    size,
		Flags:   flags,
		State:   state,
		KeyHash: 0,
	}
	seg.indexCnt++
	_ = idx // 索引在后续 flushIndex 时持久化
}

// ============================================================================
// 读取路径
// ============================================================================

// ReadMessage 从段中读取消息 (零拷贝)
func (seg *Segment) ReadMessage(offset uint64) (*types.Message, error) {
	seg.mu.RLock()
	defer seg.mu.RUnlock()

	if offset >= uint64(seg.mmap.Len()) {
		return nil, fmt.Errorf("offset out of bounds")
	}

	data := seg.mmap.Data()
	recordSize := binary.LittleEndian.Uint32(data[offset:])
	record := data[offset+4 : offset+4+uint64(recordSize)]

	return seg.decodeMessageRecord(record)
}

func (seg *Segment) decodeMessageRecord(data []byte) (*types.Message, error) {
	off := 0

	if off+2 > len(data) {
		return nil, fmt.Errorf("corrupted record: too short")
	}
	topicLen := int(binary.LittleEndian.Uint16(data[off:]))
	off += 2
	if off+topicLen > len(data) {
		return nil, fmt.Errorf("corrupted record: topic")
	}
	topic := string(data[off : off+topicLen])
	off += topicLen

	if off+8 > len(data) {
		return nil, fmt.Errorf("corrupted record: timestamp")
	}
	ts := time.Unix(0, int64(binary.LittleEndian.Uint64(data[off:])))
	off += 8

	if off+4 > len(data) {
		return nil, fmt.Errorf("corrupted record: payload len")
	}
	payloadLen := int(binary.LittleEndian.Uint32(data[off:]))
	off += 4
	if off+payloadLen > len(data) {
		return nil, fmt.Errorf("corrupted record: payload")
	}
	payload := make([]byte, payloadLen)
	copy(payload, data[off:off+payloadLen])
	off += payloadLen

	var envelope []byte
	if off+4 <= len(data) {
		envLen := int(binary.LittleEndian.Uint32(data[off:]))
		off += 4
		if envLen > 0 && off+envLen <= len(data) {
			envelope = make([]byte, envLen)
			copy(envelope, data[off:off+envLen])
			off += envLen
		}
	}

	return &types.Message{
		TopicName:   topic,
		Timestamp:   ts,
		Payload:     payload,
		PayloadSize: payloadLen,
		Envelope:    envelope,
		State:       types.StateCommitted,
	}, nil
}

// ============================================================================
// ACK 与段回收 (Queue)
// ============================================================================

// AckMessage 确认消息
func (seg *Segment) AckMessage(msgID uint64) {
	atomic.AddInt64(&seg.ackCount, 1)
}

// IsFullyAcked 是否所有消息都已确认
func (seg *Segment) IsFullyAcked() bool {
	return atomic.LoadInt64(&seg.ackCount) >= atomic.LoadInt64(&seg.totalMsgs)
}

// ============================================================================
// 引用计数 (Mailbox)
// ============================================================================

// IncRef 增加引用计数
func (seg *Segment) IncRef() {
	atomic.AddInt32(&seg.refCount, 1)
}

// DecRef 减少引用计数
func (seg *Segment) DecRef() {
	atomic.AddInt32(&seg.refCount, -1)
}

// RefCount 获取当前引用计数
func (seg *Segment) RefCount() int32 {
	return atomic.LoadInt32(&seg.refCount)
}

// ============================================================================
// 存储分层管理
// ============================================================================

func (sm *SegmentManager) tierManagerLoop(ctx context.Context) {
	defer sm.wg.Done()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-sm.closeCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			sm.manageTiers()
		}
	}
}

func (sm *SegmentManager) manageTiers() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	now := time.Now()

	for topic, seg := range sm.activeSegments {
		// 活跃段达到大小阈值或时间阈值时封闭
		if seg.writeOff >= sm.cfg.SegmentSize/2 || now.Sub(seg.createdAt) > sm.cfg.HotRetention {
			seg.Seal()
			sm.topicSegments[topic] = append(sm.topicSegments[topic], seg)
			delete(sm.activeSegments, topic)
		}
	}

	// 温 -> 冷迁移
	for topic, segs := range sm.topicSegments {
		var remaining []*Segment
		for _, seg := range segs {
			if now.Sub(seg.createdAt) > sm.cfg.ColdRetention && seg.tier == TierWarm {
				seg.Archive()
			}
			if seg.tier != TierCold || !seg.CanRecycle() {
				remaining = append(remaining, seg)
			}
		}
		sm.topicSegments[topic] = remaining
	}
}

func (sm *SegmentManager) segmentGCLoop(ctx context.Context) {
	defer sm.wg.Done()

	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-sm.closeCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			sm.collectGarbage()
		}
	}
}

func (sm *SegmentManager) collectGarbage() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for topic, segs := range sm.topicSegments {
		var remaining []*Segment
		for _, seg := range segs {
			if seg.CanRecycle() {
				seg.Close()
				os.Remove(seg.path)
			} else {
				remaining = append(remaining, seg)
			}
		}
		sm.topicSegments[topic] = remaining
	}
}

// ============================================================================
// Segment 操作方法
// ============================================================================

// Seal 密封段，变为只读
func (seg *Segment) Seal() {
	seg.closedAt = time.Now()
	seg.tier = TierWarm
	atomic.StoreInt32(&seg.status, segStatusSealed)

	// 更新头部
	if seg.mmap != nil && seg.mmap.Len() >= 16 {
		data := seg.mmap.Data()
		binary.LittleEndian.PutUint64(data[16:24], uint64(seg.closedAt.UnixNano()))
	}
}

// Archive 归档段，压缩
func (seg *Segment) Archive() {
	seg.tier = TierCold
	atomic.StoreInt32(&seg.status, segStatusArchived)

	// 压缩到 .cold 文件
	compressedPath := seg.path + ".cold"
	data, err := os.ReadFile(seg.path)
	if err != nil {
		return
	}

	var buf bytes.Buffer
	enc, _ := zstd.NewWriter(&buf)
	enc.Write(data)
	enc.Close()
	os.WriteFile(compressedPath, buf.Bytes(), 0644)
}

// CanRecycle 判断段是否可以回收
func (seg *Segment) CanRecycle() bool {
	// Queue: 全部 ACK
	// Mailbox: 引用计数为 0
	// Stream: TTL 过期
	switch {
	case seg.IsFullyAcked():
		return true
	case seg.RefCount() <= 0 && seg.tier == TierCold:
		return true
	case seg.tier == TierCold && time.Since(seg.closedAt) > 30*24*time.Hour:
		return true
	}
	return false
}

// Close 关闭段
func (seg *Segment) Close() {
	if seg.mmap != nil {
		seg.mmap.Close()
		seg.mmap = nil
	}
	if seg.file != nil {
		seg.file.Close()
		seg.file = nil
	}
}

// ============================================================================
// Topic 级别操作
// ============================================================================

// GetSegments 获取 Topic 的所有段
func (sm *SegmentManager) GetSegments(topic string) []*Segment {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	segs := sm.topicSegments[topic]

	if active, ok := sm.activeSegments[topic]; ok {
		segs = append(segs, active)
	}

	return segs
}

// ============================================================================
// 大消息临时区 (背压控制)
// ============================================================================

// TempWriteBuffer 大消息临时区写入缓冲区
type TempWriteBuffer struct {
	pendingBytes int64
	highWater    int64
	lowWater     int64
	cond         *sync.Cond
}

// NewTempWriteBuffer 创建临时写入缓冲区
func NewTempWriteBuffer(highWater, lowWater int64) *TempWriteBuffer {
	return &TempWriteBuffer{
		highWater: highWater,
		lowWater:  lowWater,
		cond:      sync.NewCond(&sync.Mutex{}),
	}
}

// WaitIfOverHighWater 超过高水位时阻塞等待
func (b *TempWriteBuffer) WaitIfOverHighWater(ctx context.Context, size int64) error {
	b.cond.L.Lock()
	defer b.cond.L.Unlock()

	// 简单实现: 检查并阻塞
	for atomic.LoadInt64(&b.pendingBytes)+size > b.highWater {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		// 等待或降级为同步写
		time.Sleep(1 * time.Millisecond)
	}

	atomic.AddInt64(&b.pendingBytes, size)
	return nil
}

// Release 释放缓冲区空间
func (b *TempWriteBuffer) Release(size int64) {
	atomic.AddInt64(&b.pendingBytes, -size)
	b.cond.L.Lock()
	b.cond.Broadcast()
	b.cond.L.Unlock()
}
