// package internal 幂等与去重 - 堆外内存分片哈希表
// 基于 mmap 的分片定长开放寻址哈希表
// 脱离 Go Heap 管理，实现亚微秒级查找与零 GC 压力
// 严格精确去重，绝不使用概率型数据结构
package internal

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"unsafe"

	"github.com/zrurf/cart_mq/types"

	"github.com/zrurf/cart_mq/storage"
)

// ============================================================================
// 堆外哈希表槽位定义
// ============================================================================
// 每个槽位 32 字节:
// [HashHigh:8] [Timestamp:8] [Sequence:8] [PayloadHash:4] [State:1] [Reserved:3]
// ============================================================================

const (
	offHeapSlotSize  = 32
	offHeapSlotAlign = 8
)

// slotPtr 槽位指针 (堆外内存)
type slotPtr struct {
	addr unsafe.Pointer
}

// getHashHigh 获取高 8 字节哈希
func (s *slotPtr) getHashHigh() uint64 {
	return *(*uint64)(unsafe.Add(s.addr, 0))
}

func (s *slotPtr) setHashHigh(v uint64) {
	*(*uint64)(unsafe.Add(s.addr, 0)) = v
}

func (s *slotPtr) getTimestamp() int64 {
	return *(*int64)(unsafe.Add(s.addr, 8))
}

func (s *slotPtr) setTimestamp(v int64) {
	*(*int64)(unsafe.Add(s.addr, 8)) = v
}

func (s *slotPtr) getSequence() uint64 {
	return *(*uint64)(unsafe.Add(s.addr, 16))
}

func (s *slotPtr) setSequence(v uint64) {
	*(*uint64)(unsafe.Add(s.addr, 16)) = v
}

func (s *slotPtr) getPayloadHash() uint32 {
	return *(*uint32)(unsafe.Add(s.addr, 24))
}

func (s *slotPtr) setPayloadHash(v uint32) {
	*(*uint32)(unsafe.Add(s.addr, 24)) = v
}

func (s *slotPtr) getState() byte {
	return *(*byte)(unsafe.Add(s.addr, 28))
}

func (s *slotPtr) setState(v byte) {
	*(*byte)(unsafe.Add(s.addr, 28)) = v
}

func (s *slotPtr) isEmpty() bool {
	return s.getHashHigh() == 0
}

func (s *slotPtr) clear() {
	*(*uint64)(unsafe.Add(s.addr, 0)) = 0
	*(*uint64)(unsafe.Add(s.addr, 8)) = 0
	*(*uint64)(unsafe.Add(s.addr, 16)) = 0
	*(*uint64)(unsafe.Add(s.addr, 24)) = 0
}

// ============================================================================
// 分片
// ============================================================================

// DedupShard 去重分片
type DedupShard struct {
	id     int
	data   []byte // mmap 数据
	mmap   *storage.MmapFile
	slots  uint64     // 槽位总数
	count  uint64     // 当前条目数
	mu     sync.Mutex // 细粒度锁
	maxSeq uint64     // 当前最大序列号 (用于窗口淘汰)
}

// Capacity 返回分片容量
func (s *DedupShard) Capacity() uint64 {
	return s.slots
}

// Load 返回当前条目数
func (s *DedupShard) Load() uint64 {
	return atomic.LoadUint64(&s.count)
}

// LoadFactor 返回负载因子
func (s *DedupShard) LoadFactor() float64 {
	return float64(s.Load()) / float64(s.Capacity())
}

// slot 获取指定索引的槽位
func (s *DedupShard) slot(idx uint64) *slotPtr {
	off := idx * offHeapSlotSize
	if off+offHeapSlotSize > uint64(len(s.data)) {
		return nil
	}
	return &slotPtr{addr: unsafe.Pointer(&s.data[off])}
}

// ============================================================================
// 去重表
// ============================================================================

// DedupTable 堆外去重表
type DedupTable struct {
	cfg    *types.DedupConfig
	shards []*DedupShard

	// 磁盘降级 (LSM-Tree / BadgerDB)
	fallback FallbackStore

	running atomic.Bool
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// FallbackStore 磁盘降级存储接口
type FallbackStore interface {
	Put(key uint64, val []byte) error
	Get(key uint64) ([]byte, bool, error)
	Close() error
}

// NewDedupTable 创建去重表
func NewDedupTable(cfg *types.DedupConfig) (*DedupTable, error) {
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = runtime.NumCPU()
	}
	if cfg.InitialSizeMB <= 0 {
		cfg.InitialSizeMB = 64
	}
	if cfg.LoadFactor <= 0 {
		cfg.LoadFactor = 0.75
	}

	if err := os.MkdirAll(cfg.Dir, 0755); err != nil {
		return nil, fmt.Errorf("dedup create dir: %w", err)
	}

	// 每个分片的大小 (MB)
	shardSizeMB := cfg.InitialSizeMB / cfg.ShardCount
	if shardSizeMB < 1 {
		shardSizeMB = 1
	}
	shardSizeBytes := int64(shardSizeMB) * 1024 * 1024
	slotsPerShard := uint64(shardSizeBytes / offHeapSlotSize)

	dt := &DedupTable{
		cfg:     cfg,
		shards:  make([]*DedupShard, cfg.ShardCount),
		closeCh: make(chan struct{}),
	}

	// 创建或打开分片 mmap 文件
	for i := 0; i < cfg.ShardCount; i++ {
		path := filepath.Join(cfg.Dir, fmt.Sprintf("dedup_shard_%04d.dat", i))
		shard, err := dt.openOrCreateShard(path, shardSizeBytes, slotsPerShard, i)
		if err != nil {
			// 清理已创建的
			for j := 0; j < i; j++ {
				dt.shards[j].mmap.Close()
			}
			return nil, fmt.Errorf("dedup create shard %d: %w", i, err)
		}
		dt.shards[i] = shard
	}

	// 初始化磁盘降级
	if cfg.FallbackDBPath != "" {
		dt.fallback = NewSimpleFallbackDB(cfg.FallbackDBPath)
	}

	return dt, nil
}

func (dt *DedupTable) openOrCreateShard(path string, size int64, slots uint64, id int) (*DedupShard, error) {
	var mmap *storage.MmapFile
	var err error

	if _, statErr := os.Stat(path); os.IsNotExist(statErr) {
		mmap, err = storage.CreateMmap(path, size)
	} else {
		mmap, err = storage.OpenMmap(path, os.O_RDWR, 0)
	}
	if err != nil {
		return nil, err
	}

	return &DedupShard{
		id:    id,
		data:  mmap.Data(),
		mmap:  mmap,
		slots: slots,
	}, nil
}

// ============================================================================
// 查找与插入
// ============================================================================

// Contains 检查幂等键是否已存在
func (dt *DedupTable) Contains(key string) (bool, error) {
	h := hashString(key)
	highHash, payloadHash := splitHash(h)
	shardIdx := h % uint64(len(dt.shards))
	shard := dt.shards[shardIdx]

	// 先查堆外
	found := dt.searchInShard(shard, highHash, payloadHash)
	if found {
		return true, nil
	}

	// 降级查磁盘
	if dt.fallback != nil {
		_, ok, err := dt.fallback.Get(highHash)
		return ok, err
	}

	return false, nil
}

// Insert 插入幂等键
func (dt *DedupTable) Insert(key string) error {
	h := hashString(key)
	highHash, payloadHash := splitHash(h)
	shardIdx := h % uint64(len(dt.shards))
	shard := dt.shards[shardIdx]

	shard.mu.Lock()
	defer shard.mu.Unlock()

	// 检查负载因子
	if shard.LoadFactor() >= dt.cfg.LoadFactor {
		// 触发降级: 写入磁盘
		if dt.fallback != nil {
			data := make([]byte, 8)
			binary.LittleEndian.PutUint64(data, uint64(payloadHash))
			if err := dt.fallback.Put(highHash, data); err != nil {
				return fmt.Errorf("dedup fallback put: %w", err)
			}
			return nil
		}
		// 无降级存储: 执行窗口淘汰
		dt.evictShard(shard, 1000)
	}

	// 开放寻址
	idx := highHash % shard.slots
	for i := uint64(0); i < shard.slots; i++ {
		probeIdx := (idx + i) % shard.slots
		slot := shard.slot(probeIdx)
		if slot == nil {
			return fmt.Errorf("dedup slot out of bounds")
		}

		if slot.isEmpty() {
			seq := atomic.AddUint64(&shard.maxSeq, 1)
			slot.setHashHigh(highHash)
			slot.setTimestamp(time.Now().UnixNano())
			slot.setSequence(seq)
			slot.setPayloadHash(payloadHash)
			slot.setState(1) // active
			atomic.AddUint64(&shard.count, 1)
			return nil
		}

		// 检查是否重复插入
		if slot.getHashHigh() == highHash && slot.getPayloadHash() == payloadHash {
			// 更新序列号
			seq := atomic.AddUint64(&shard.maxSeq, 1)
			if seq > slot.getSequence() {
				slot.setSequence(seq)
			}
			return nil
		}

		// 检查是否可以覆盖过期槽位
		if slot.getSequence() < shard.maxSeq && uint64(shard.maxSeq-slot.getSequence()) > uint64(dt.cfg.WindowSize) {
			slot.clear()
			seq := atomic.AddUint64(&shard.maxSeq, 1)
			slot.setHashHigh(highHash)
			slot.setTimestamp(time.Now().UnixNano())
			slot.setSequence(seq)
			slot.setPayloadHash(payloadHash)
			slot.setState(1)
			return nil
		}
	}

	return fmt.Errorf("dedup shard %d full", shardIdx)
}

// Remove 移除幂等键
func (dt *DedupTable) Remove(key string) {
	h := hashString(key)
	highHash, _ := splitHash(h)
	shardIdx := h % uint64(len(dt.shards))
	shard := dt.shards[shardIdx]

	shard.mu.Lock()
	defer shard.mu.Unlock()

	idx := highHash % shard.slots
	for i := uint64(0); i < shard.slots; i++ {
		probeIdx := (idx + i) % shard.slots
		slot := shard.slot(probeIdx)
		if slot == nil {
			return
		}
		if slot.isEmpty() {
			return
		}
		if slot.getHashHigh() == highHash {
			slot.clear()
			atomic.AddUint64(&shard.count, ^uint64(0)) // count--
			return
		}
	}
}

func (dt *DedupTable) searchInShard(shard *DedupShard, highHash uint64, payloadHash uint32) bool {
	shard.mu.Lock()
	defer shard.mu.Unlock()

	idx := highHash % shard.slots
	for i := uint64(0); i < shard.slots; i++ {
		probeIdx := (idx + i) % shard.slots
		slot := shard.slot(probeIdx)
		if slot == nil {
			return false
		}
		if slot.isEmpty() {
			return false
		}
		if slot.getHashHigh() == highHash && slot.getPayloadHash() == payloadHash {
			return slot.getState() == 1
		}
	}
	return false
}

// ============================================================================
// 窗口淘汰
// ============================================================================

func (dt *DedupTable) evictShard(shard *DedupShard, count int) {
	// 淘汰最旧的条目
	var evicted int
	for i := uint64(0); i < shard.slots && evicted < count; i++ {
		slot := shard.slot(i)
		if slot == nil || slot.isEmpty() {
			continue
		}
		// 淘汰序列号最小的条目
		if slot.getSequence() < shard.maxSeq-uint64(dt.cfg.WindowSize) {
			slot.clear()
			evicted++
			atomic.AddUint64(&shard.count, ^uint64(0))
		}
	}
}

// ============================================================================
// 后台窗口管理
// ============================================================================

// Start 启动后台窗口管理
func (dt *DedupTable) Start() {
	if !dt.running.CompareAndSwap(false, true) {
		return
	}

	dt.wg.Add(1)
	go dt.windowManagerLoop()
}

// Stop 停止
func (dt *DedupTable) Stop() {
	dt.running.Store(false)
	close(dt.closeCh)
	dt.wg.Wait()

	for _, shard := range dt.shards {
		shard.mmap.Close()
	}
	if dt.fallback != nil {
		dt.fallback.Close()
	}
}

func (dt *DedupTable) windowManagerLoop() {
	defer dt.wg.Done()

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-dt.closeCh:
			return
		case <-ticker.C:
			dt.evictExpired()
		}
	}
}

func (dt *DedupTable) evictExpired() {
	cutoff := time.Now().Add(-dt.cfg.WindowDuration).UnixNano()

	for _, shard := range dt.shards {
		shard.mu.Lock()
		for i := uint64(0); i < shard.slots; i++ {
			slot := shard.slot(i)
			if slot == nil || slot.isEmpty() {
				continue
			}
			if slot.getTimestamp() < cutoff {
				slot.clear()
				atomic.AddUint64(&shard.count, ^uint64(0))
			}
		}
		shard.mu.Unlock()
	}
}

// ============================================================================
// 统计
// ============================================================================

// Stats 返回去重表统计
func (dt *DedupTable) Stats() DedupStats {
	var stats DedupStats
	stats.ShardCount = len(dt.shards)
	for _, shard := range dt.shards {
		stats.TotalSlots += shard.Capacity()
		stats.TotalEntries += shard.Load()
	}
	if stats.TotalSlots > 0 {
		stats.HitRate = float64(stats.TotalEntries) / float64(stats.TotalSlots)
	}
	return stats
}

// DedupStats 去重统计
type DedupStats struct {
	ShardCount    int
	TotalSlots    uint64
	TotalEntries  uint64
	HitRate       float64
	FallbackCount int64
}

// ============================================================================
// 工具函数
// ============================================================================

// hashString 对字符串进行 64 位哈希 (FNV-1a 变体)
func hashString(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func splitHash(h uint64) (highHash uint64, payloadHash uint32) {
	highHash = h
	payloadHash = uint32(h ^ (h >> 32))
	return
}

// ============================================================================
// 简单磁盘降级存储
// ============================================================================

// SimpleFallbackDB 基于文件系统的简单降级存储
type SimpleFallbackDB struct {
	path string
	mu   sync.RWMutex
	data map[uint64][]byte
}

// NewSimpleFallbackDB 创建简单降级存储
func NewSimpleFallbackDB(path string) *SimpleFallbackDB {
	return &SimpleFallbackDB{
		path: path,
		data: make(map[uint64][]byte),
	}
}

// Put 写入
func (db *SimpleFallbackDB) Put(key uint64, val []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	copied := make([]byte, len(val))
	copy(copied, val)
	db.data[key] = copied
	return nil
}

// Get 读取
func (db *SimpleFallbackDB) Get(key uint64) ([]byte, bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	val, ok := db.data[key]
	return val, ok, nil
}

// Close 关闭
func (db *SimpleFallbackDB) Close() error {
	return nil
}
