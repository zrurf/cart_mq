// package internal 调度器 - 分层时间轮 + 增量快照
// 处理延时消息、超时控制、Request-Reply 池化管理
package internal

import (
	"container/list"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// 分层时间轮
// ============================================================================
// L1: 精度 10ms, 100 槽 (1 秒周期)
// L2: 精度 1s, 60 槽 (1 分钟周期)
// L3: 精度 1min, 60 槽 (1 小时周期)
// ============================================================================

// TimingWheel 分层时间轮
type TimingWheel struct {
	cfg *types.SchedulerConfig

	// L1: 毫秒级
	l1 *wheelLayer
	// L2: 秒级
	l2 *wheelLayer
	// L3: 分钟级
	l3 *wheelLayer

	currentTime atomic.Int64 // 当前 tick (毫秒)

	// 协程控制
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	running atomic.Bool
}

// wheelLayer 单层时间轮
type wheelLayer struct {
	slots   []*list.List // 槽位
	slotCnt int
	tickMs  int64 // 每个 tick 的毫秒数
	current int   // 当前指针位置
	mu      sync.Mutex
	next    *wheelLayer // 下一层 (更粗粒度)
}

// TimerTask 定时任务
type TimerTask struct {
	ID         uint64
	Deadline   time.Time
	Callback   func() // 到期回调
	Data       interface{}
	RetryCount int
	MaxRetries int
}

// NewTimingWheel 创建分层时间轮
func NewTimingWheel(cfg *types.SchedulerConfig) *TimingWheel {
	ctx, cancel := context.WithCancel(context.Background())

	tw := &TimingWheel{
		cfg:    cfg,
		ctx:    ctx,
		cancel: cancel,
	}

	// L1: 10ms * 100 = 1s
	tw.l1 = newWheelLayer(cfg.TWheelSlotsL1, int64(cfg.TWheelTickMs))
	// L2: 1s * 60 = 1min
	tw.l2 = newWheelLayer(cfg.TWheelSlotsL2, 1000)
	// L3: 1min * 60 = 1h
	tw.l3 = newWheelLayer(cfg.TWheelSlotsL3, 60*1000)

	// 级联
	tw.l1.next = tw.l2
	tw.l2.next = tw.l3

	return tw
}

func newWheelLayer(slots int, tickMs int64) *wheelLayer {
	w := &wheelLayer{
		slots:   make([]*list.List, slots),
		slotCnt: slots,
		tickMs:  tickMs,
	}
	for i := 0; i < slots; i++ {
		w.slots[i] = list.New()
	}
	return w
}

// Start 启动时间轮
func (tw *TimingWheel) Start() error {
	if !tw.running.CompareAndSwap(false, true) {
		return nil
	}

	tw.currentTime.Store(time.Now().UnixMilli())

	tw.wg.Add(1)
	go tw.tickLoop()
	return nil
}

// Stop 停止时间轮
func (tw *TimingWheel) Stop() {
	tw.cancel()
	tw.running.Store(false)
	tw.wg.Wait()
}

func (tw *TimingWheel) tickLoop() {
	defer tw.wg.Done()

	tickerInterval := time.Duration(tw.cfg.TWheelTickMs) * time.Millisecond
	ticker := time.NewTicker(tickerInterval)
	defer ticker.Stop()

	for {
		select {
		case <-tw.ctx.Done():
			return
		case <-ticker.C:
			tw.advance()
		}
	}
}

func (tw *TimingWheel) advance() {
	now := time.Now().UnixMilli()
	tw.currentTime.Store(now)

	// 推进 L1
	tw.l1.mu.Lock()
	tw.l1.current = (tw.l1.current + 1) % tw.l1.slotCnt
	expired := tw.expireSlot(tw.l1, tw.l1.current)
	tw.l1.mu.Unlock()

	// 执行到期任务
	for _, task := range expired {
		tw.executeTask(task)
	}

	// 检查是否需要推进 L2
	if tw.l1.current == 0 {
		tw.l2.mu.Lock()
		tw.l2.current = (tw.l2.current + 1) % tw.l2.slotCnt
		cascadedFromL2 := tw.cascadeFrom(tw.l2, tw.l2.current)
		tw.l2.mu.Unlock()
		// 将 L2 的任务级联到 L1
		for _, task := range cascadedFromL2 {
			tw.Add(task)
		}

		// 检查 L3
		if tw.l2.current == 0 {
			tw.l3.mu.Lock()
			tw.l3.current = (tw.l3.current + 1) % tw.l3.slotCnt
			cascadedFromL3 := tw.cascadeFrom(tw.l3, tw.l3.current)
			tw.l3.mu.Unlock()
			for _, task := range cascadedFromL3 {
				tw.Add(task)
			}
		}
	}
}

func (tw *TimingWheel) expireSlot(w *wheelLayer, idx int) []*TimerTask {
	slot := w.slots[idx]
	var tasks []*TimerTask

	e := slot.Front()
	for e != nil {
		task := e.Value.(*TimerTask)
		next := e.Next()
		slot.Remove(e)

		// 检查是否真正到期
		if time.Now().After(task.Deadline) {
			tasks = append(tasks, task)
		} else {
			// 未到期，计算应该在哪个 slot
			remainingMs := task.Deadline.Sub(time.Now()).Milliseconds()
			if remainingMs > 0 {
				slot.PushBack(task)
			} else {
				tasks = append(tasks, task)
			}
		}
		e = next
	}

	return tasks
}

// cascadeFrom 从上层级联任务到下层
func (tw *TimingWheel) cascadeFrom(w *wheelLayer, idx int) []*TimerTask {
	slot := w.slots[idx]
	var tasks []*TimerTask

	e := slot.Front()
	for e != nil {
		task := e.Value.(*TimerTask)
		next := e.Next()
		slot.Remove(e)
		e = next

		// 检查还需要多少时间
		remainingMs := task.Deadline.Sub(time.Now()).Milliseconds()
		if remainingMs <= 0 {
			tasks = append(tasks, task)
			continue
		}

		// 如果剩余时间 < 下层的一圈，级联到下层
		if remainingMs <= tw.l1.tickMs*int64(tw.l1.slotCnt) {
			tasks = append(tasks, task)
			continue
		}

		// 否则留在上层
		slot.PushBack(task)
	}

	return tasks
}

// Add 添加定时任务
func (tw *TimingWheel) Add(task *TimerTask) {
	remainingMs := task.Deadline.Sub(time.Now()).Milliseconds()
	if remainingMs <= 0 {
		// 已到期，直接执行
		go tw.executeTask(task)
		return
	}

	// 根据剩余时间确定在哪一层
	var target *wheelLayer
	var ticks int64

	switch {
	case remainingMs <= int64(tw.l1.slotCnt)*tw.l1.tickMs:
		target = tw.l1
		ticks = remainingMs / tw.l1.tickMs
	case remainingMs <= int64(tw.l2.slotCnt)*tw.l2.tickMs:
		target = tw.l2
		ticks = remainingMs / tw.l2.tickMs
	default:
		target = tw.l3
		ticks = remainingMs / tw.l3.tickMs
		// 限制不超过一圈
		if ticks >= int64(target.slotCnt) {
			ticks = int64(target.slotCnt) - 1
		}
	}

	target.mu.Lock()
	slotIdx := (target.current + int(ticks)) % target.slotCnt
	target.slots[slotIdx].PushBack(task)
	target.mu.Unlock()
}

func (tw *TimingWheel) executeTask(task *TimerTask) {
	if task.Callback != nil {
		// 防止 panic 导致时间轮崩溃
		defer func() {
			if r := recover(); r != nil {
				// 重试逻辑
				if task.RetryCount < task.MaxRetries {
					task.RetryCount++
					task.Deadline = time.Now().Add(time.Second)
					tw.Add(task)
				}
			}
		}()
		task.Callback()
	}
}

// AddDelay 添加延时任务 (AFTER duration)
func (tw *TimingWheel) AddDelay(delay time.Duration, callback func()) *TimerTask {
	task := &TimerTask{
		ID:         atomic.AddUint64(&taskIDCounter, 1),
		Deadline:   time.Now().Add(delay),
		Callback:   callback,
		MaxRetries: 3,
	}
	tw.Add(task)
	return task
}

var taskIDCounter uint64

// AddAt 添加定时任务 (AT time)
func (tw *TimingWheel) AddAt(at time.Time, callback func()) *TimerTask {
	task := &TimerTask{
		ID:         atomic.AddUint64(&taskIDCounter, 1),
		Deadline:   at,
		Callback:   callback,
		MaxRetries: 3,
	}
	tw.Add(task)
	return task
}

// ============================================================================
// Request-Reply 池化管理
// ============================================================================

// ReplyPool 应答池
type ReplyPool struct {
	poolSize int
	pools    []*ReplyPoolSlot
	mu       sync.Mutex
}

// ReplyPoolSlot 应答池槽位
type ReplyPoolSlot struct {
	ID            int
	CorrelationID string
	InUse         bool
	CreatedAt     time.Time
	ResultCh      chan *types.Message
	TimeoutAt     time.Time
}

// NewReplyPool 创建应答池
func NewReplyPool(poolSize int) *ReplyPool {
	pool := &ReplyPool{
		poolSize: poolSize,
		pools:    make([]*ReplyPoolSlot, poolSize),
	}
	for i := 0; i < poolSize; i++ {
		pool.pools[i] = &ReplyPoolSlot{
			ID:       i,
			ResultCh: make(chan *types.Message, 1),
		}
	}
	return pool
}

// Acquire 获取一个应答槽位
func (p *ReplyPool) Acquire(correlationID string, timeout time.Duration) (*ReplyPoolSlot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, slot := range p.pools {
		if !slot.InUse {
			slot.InUse = true
			slot.CorrelationID = correlationID
			slot.CreatedAt = time.Now()
			slot.TimeoutAt = time.Now().Add(timeout)
			return slot, nil
		}
	}

	return nil, fmt.Errorf("reply pool exhausted (%d slots)", p.poolSize)
}

// Release 释放应答槽位
func (p *ReplyPool) Release(slotID int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if slotID < 0 || slotID >= len(p.pools) {
		return
	}

	slot := p.pools[slotID]
	slot.InUse = false
	slot.CorrelationID = ""

	// 清空 channel
	select {
	case <-slot.ResultCh:
	default:
	}
}

// Find 根据 CorrelationID 查找槽位
func (p *ReplyPool) Find(correlationID string) *ReplyPoolSlot {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, slot := range p.pools {
		if slot.InUse && slot.CorrelationID == correlationID {
			return slot
		}
	}
	return nil
}

// ============================================================================
// 增量快照管理器
// ============================================================================

// SnapshotManager 增量快照管理器
// 每 10秒一个 Epoch，后台协程仅将变更的游标批量追加写入快照文件
type SnapshotManager struct {
	cfg *types.SchedulerConfig

	// 脏游标集合 (Epoch 内变更的游标)
	dirtyCursors map[string]*types.Cursor
	mu           sync.Mutex

	// 基础快照
	baseSnapshot *CursorSnapshot

	running atomic.Bool
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// CursorSnapshot 游标快照
type CursorSnapshot struct {
	Epoch     uint64             // Epoch 编号
	CreatedAt time.Time          // 快照创建时间
	Cursors   map[string]*types.Cursor // 游标 ID -> 状态
}

// NewSnapshotManager 创建快照管理器
func NewSnapshotManager(cfg *types.SchedulerConfig) (*SnapshotManager, error) {
	if err := os.MkdirAll(cfg.SnapshotDir, 0755); err != nil {
		return nil, fmt.Errorf("snapshot create dir: %w", err)
	}

	return &SnapshotManager{
		cfg:          cfg,
		dirtyCursors: make(map[string]*types.Cursor),
		baseSnapshot: &CursorSnapshot{
			Epoch:   0,
			Cursors: make(map[string]*types.Cursor),
		},
		closeCh: make(chan struct{}),
	}, nil
}

// Start 启动快照管理
func (sm *SnapshotManager) Start(ctx context.Context) error {
	if !sm.running.CompareAndSwap(false, true) {
		return nil
	}

	sm.wg.Add(1)
	go sm.snapshotLoop(ctx)
	return nil
}

// Stop 停止
func (sm *SnapshotManager) Stop() {
	sm.running.Store(false)
	close(sm.closeCh)
	sm.wg.Wait()

	// 最后一次全量快照
	sm.takeSnapshot()
}

func (sm *SnapshotManager) snapshotLoop(ctx context.Context) {
	defer sm.wg.Done()

	ticker := time.NewTicker(sm.cfg.SnapshotInterval)
	defer ticker.Stop()

	for {
		select {
		case <-sm.closeCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			sm.takeIncrementalSnapshot()
		}
	}
}

// MarkDirty 标记游标为脏 (变更后调用)
func (sm *SnapshotManager) MarkDirty(cursor *types.Cursor) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	cursor.UpdatedAt = time.Now()
	sm.dirtyCursors[cursor.ID] = cursor
}

// takeIncrementalSnapshot 执行增量快照
func (sm *SnapshotManager) takeIncrementalSnapshot() {
	sm.mu.Lock()
	dirty := sm.dirtyCursors
	sm.dirtyCursors = make(map[string]*types.Cursor)
	sm.mu.Unlock()

	if len(dirty) == 0 {
		return
	}

	// 写入增量快照文件
	epoch := uint64(time.Now().UnixNano())
	path := filepath.Join(sm.cfg.SnapshotDir, fmt.Sprintf("snapshot_%020d.inc", epoch))

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0644)
	if err != nil {
		return
	}
	defer file.Close()

	for _, cursor := range dirty {
		// 写入游标状态
		fmt.Fprintf(file, "%s,%s,%d,%d,%d\n",
			cursor.ID, cursor.TopicName, cursor.SegmentID,
			cursor.Offset, cursor.GlobalOff)
	}

	// 合并到基础快照
	for id, cursor := range dirty {
		sm.baseSnapshot.Cursors[id] = cursor
	}
	sm.baseSnapshot.Epoch = epoch
}

// takeSnapshot 执行全量快照
func (sm *SnapshotManager) takeSnapshot() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	path := filepath.Join(sm.cfg.SnapshotDir, "snapshot.base")

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return
	}
	defer file.Close()

	for _, cursor := range sm.baseSnapshot.Cursors {
		fmt.Fprintf(file, "%s,%s,%d,%d,%d\n",
			cursor.ID, cursor.TopicName, cursor.SegmentID,
			cursor.Offset, cursor.GlobalOff)
	}
}
