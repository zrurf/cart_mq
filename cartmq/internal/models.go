// package internal 模型层 - 高层业务语义实现
// Log:    广播追加日志 (Stream)
// Broadcast: 广播无状态推送 (Stream)
// Order:  竞争消费队列 (Queue) + 强幂等
// Mailbox: 独立游标拉取 (RefCountedStream) + 引用计数
// Request: RPC 双向 ACK (Queue) + Reply 池 + 超时
package internal

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Log model - 广播追加日志
// ============================================================================

// LogModel 日志模型 - 基于 Stream，广播追加，无 ACK
type LogModel struct {
	topic  *types.Topic
	stream *Stream

	// 订阅者列表
	subscribers map[string]*LogSubscriber
	subMu       sync.RWMutex

	closed atomic.Bool
}

// LogSubscriber 日志订阅者
type LogSubscriber struct {
	ID     string
	Filter *types.FilterExpr
	Ch     chan *types.Message
	ctx    context.Context
	cancel context.CancelFunc
}

// NewLogModel 创建日志模型
func NewLogModel(topic *types.Topic) *LogModel {
	return &LogModel{
		topic:       topic,
		stream:      NewStream(topic.Name),
		subscribers: make(map[string]*LogSubscriber),
	}
}

// Publish 发布消息 (广播到所有匹配的订阅者)
func (m *LogModel) Publish(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	if m.closed.Load() {
		return nil, fmt.Errorf("log model %s is closed", m.topic.Name)
	}

	off, err := m.stream.Append(ctx, msg)
	if err != nil {
		return nil, err
	}

	// 广播到所有订阅者
	m.subMu.RLock()
	defer m.subMu.RUnlock()

	for _, sub := range m.subscribers {
		select {
		case sub.Ch <- msg:
		default:
			// 订阅者消费太慢，丢弃 (Log 模型无背压)
		}
	}

	return &types.PublishResult{MessageID: off, Success: true}, nil
}

// Subscribe 订阅
func (m *LogModel) Subscribe(ctx context.Context, sub *types.Subscription) error {
	m.subMu.Lock()
	defer m.subMu.Unlock()

	if _, exists := m.subscribers[sub.ID]; exists {
		return fmt.Errorf("types.Subscriber %s already exists", sub.ID)
	}

	sctx, cancel := context.WithCancel(ctx)
	ls := &LogSubscriber{
		ID:     sub.ID,
		Filter: sub.Filter,
		Ch:     make(chan *types.Message, 10000),
		ctx:    sctx,
		cancel: cancel,
	}

	m.subscribers[sub.ID] = ls
	return nil
}

// Unsubscribe 取消订阅
func (m *LogModel) Unsubscribe(ctx context.Context, subID string) error {
	m.subMu.Lock()
	defer m.subMu.Unlock()

	sub, exists := m.subscribers[subID]
	if !exists {
		return fmt.Errorf("%w: %s", types.ErrSubscriptionNotFound, subID)
	}

	sub.cancel()
	close(sub.Ch)
	delete(m.subscribers, subID)
	return nil
}

// Pull 拉取消息
func (m *LogModel) Pull(ctx context.Context, subID string, batchSize int) ([]*types.Message, error) {
	m.subMu.RLock()
	sub, exists := m.subscribers[subID]
	m.subMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("%w: %s", types.ErrSubscriptionNotFound, subID)
	}

	var msgs []*types.Message
	for i := 0; i < batchSize; i++ {
		select {
		case msg := <-sub.Ch:
			msgs = append(msgs, msg)
		case <-ctx.Done():
			return msgs, nil
		default:
			return msgs, nil
		}
	}
	return msgs, nil
}

// Ack Log 模型无 ACK
func (m *LogModel) Ack(ctx context.Context, subID string, msgID uint64) error {
	return nil
}

// Close 关闭
func (m *LogModel) Close() error {
	m.closed.Store(true)
	m.subMu.Lock()
	defer m.subMu.Unlock()
	for _, sub := range m.subscribers {
		sub.cancel()
		close(sub.Ch)
	}
	m.subscribers = make(map[string]*LogSubscriber)
	return m.stream.Close()
}

// ============================================================================
// Broadcast model - 广播无状态推送
// ============================================================================

// BroadcastModel 广播模型 - 即发即弃，无游标
type BroadcastModel struct {
	topic  *types.Topic
	stream *Stream

	subscribers map[string]*BroadcastSubscriber
	subMu       sync.RWMutex

	running atomic.Bool
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// BroadcastSubscriber 广播订阅者
type BroadcastSubscriber struct {
	ID     string
	Filter *types.FilterExpr
	Ch     chan *types.Message
	cancel context.CancelFunc
}

// NewBroadcastModel 创建广播模型
func NewBroadcastModel(topic *types.Topic) *BroadcastModel {
	bm := &BroadcastModel{
		topic:       topic,
		stream:      NewStream(topic.Name),
		subscribers: make(map[string]*BroadcastSubscriber),
		closeCh:     make(chan struct{}),
	}
	bm.running.Store(true)
	return bm
}

// Start 启动广播模型
func (m *BroadcastModel) Start() {
	m.running.Store(true)
}

// Publish 发布消息 (推送到所有订阅者)
func (m *BroadcastModel) Publish(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	if !m.running.Load() {
		return nil, fmt.Errorf("broadcast model %s is stopped", m.topic.Name)
	}

	off, _ := m.stream.Append(ctx, msg)

	m.subMu.RLock()
	defer m.subMu.RUnlock()

	for _, sub := range m.subscribers {
		if sub.Filter != nil {
			// 过滤 (简化: 全部发送)
		}
		select {
		case sub.Ch <- msg:
		default:
			// 慢消费者跳过
		}
	}

	return &types.PublishResult{MessageID: off, Success: true}, nil
}

// Subscribe 订阅
func (m *BroadcastModel) Subscribe(ctx context.Context, sub *types.Subscription) error {
	m.subMu.Lock()
	defer m.subMu.Unlock()

	if _, exists := m.subscribers[sub.ID]; exists {
		return fmt.Errorf("types.Subscriber %s already exists", sub.ID)
	}

	bs := &BroadcastSubscriber{
		ID:     sub.ID,
		Filter: sub.Filter,
		Ch:     make(chan *types.Message, 10000),
	}
	m.subscribers[sub.ID] = bs
	return nil
}

// Unsubscribe 取消订阅
func (m *BroadcastModel) Unsubscribe(ctx context.Context, subID string) error {
	m.subMu.Lock()
	defer m.subMu.Unlock()

	sub, exists := m.subscribers[subID]
	if !exists {
		return fmt.Errorf("%w: %s", types.ErrSubscriptionNotFound, subID)
	}

	close(sub.Ch)
	delete(m.subscribers, subID)
	return nil
}

// Pull 拉取
func (m *BroadcastModel) Pull(ctx context.Context, subID string, batchSize int) ([]*types.Message, error) {
	m.subMu.RLock()
	sub, exists := m.subscribers[subID]
	m.subMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("%w: %s", types.ErrSubscriptionNotFound, subID)
	}

	var msgs []*types.Message
	for i := 0; i < batchSize; i++ {
		select {
		case msg := <-sub.Ch:
			msgs = append(msgs, msg)
		case <-ctx.Done():
			return msgs, nil
		default:
			return msgs, nil
		}
	}
	return msgs, nil
}

// Ack 无 ACK
func (m *BroadcastModel) Ack(ctx context.Context, subID string, msgID uint64) error {
	return nil
}

// Close 关闭
func (m *BroadcastModel) Close() error {
	m.running.Store(false)
	close(m.closeCh)
	m.wg.Wait()

	m.subMu.Lock()
	defer m.subMu.Unlock()
	for _, sub := range m.subscribers {
		close(sub.Ch)
	}
	return m.stream.Close()
}

// ============================================================================
// Order model - 竞争消费队列 (强幂等)
// ============================================================================

// OrderModel 订单模型 - 基于 Queue，竞争消费，强制幂等键
type OrderModel struct {
	topic *types.Topic
	queue *Queue

	// 幂等去重
	dedup    DedupTableLike
	dedupRef *DedupTable // 持有引用以支持停止

	subscribers map[string]*OrderSubscriber
	subMu       sync.RWMutex

	deadLetters []*types.DeadLetter
	dlMu        sync.Mutex

	closed atomic.Bool
}

// DedupTableLike 去重表接口
type DedupTableLike interface {
	Contains(key string) (bool, error)
	Insert(key string) error
}

// OrderSubscriber 订单订阅者
type OrderSubscriber struct {
	ID       string
	Filter   *types.FilterExpr
	Consumer string
}

// NewOrderModel 创建订单模型
func NewOrderModel(topic *types.Topic, dedup *DedupTable) *OrderModel {
	m := &OrderModel{
		topic:       topic,
		queue:       NewQueue(topic.Name),
		dedupRef:    dedup,
		subscribers: make(map[string]*OrderSubscriber),
	}
	if dedup != nil {
		m.dedup = dedup
	}
	return m
}

// SetDedup 设置去重表 (用于测试注入 mock)
func (m *OrderModel) SetDedup(dedup DedupTableLike) {
	m.dedup = dedup
}

// Publish 发布消息 (强制幂等)
func (m *OrderModel) Publish(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	if m.closed.Load() {
		return nil, fmt.Errorf("order model %s is closed", m.topic.Name)
	}

	// 强制幂等检查
	if msg.IdempotencyKey == "" {
		return nil, fmt.Errorf("order model requires idempotency key")
	}

	// 去重检查
	if m.dedup != nil {
		exists, err := m.dedup.Contains(msg.IdempotencyKey)
		if err != nil {
			return nil, fmt.Errorf("dedup check: %w", err)
		}
		if exists {
			return &types.PublishResult{Success: true}, nil // 幂等返回
		}
	}

	// 入队
	off, err := m.queue.Enqueue(ctx, msg)
	if err != nil {
		return nil, err
	}

	// 插入去重表
	if m.dedup != nil {
		if err := m.dedup.Insert(msg.IdempotencyKey); err != nil {
			return nil, fmt.Errorf("dedup insert: %w", err)
		}
	}

	return &types.PublishResult{MessageID: off, Success: true}, nil
}

// Subscribe 订阅
func (m *OrderModel) Subscribe(ctx context.Context, sub *types.Subscription) error {
	m.subMu.Lock()
	defer m.subMu.Unlock()

	if _, exists := m.subscribers[sub.ID]; exists {
		return fmt.Errorf("types.Subscriber %s already exists", sub.ID)
	}

	m.subscribers[sub.ID] = &OrderSubscriber{
		ID:       sub.ID,
		Filter:   sub.Filter,
		Consumer: sub.Metadata["consumer"],
	}
	return nil
}

// Unsubscribe 取消订阅
func (m *OrderModel) Unsubscribe(ctx context.Context, subID string) error {
	m.subMu.Lock()
	defer m.subMu.Unlock()
	delete(m.subscribers, subID)
	return nil
}

// Pull 竞争消费 (轮询一个可用消费者)
func (m *OrderModel) Pull(ctx context.Context, subID string, batchSize int) ([]*types.Message, error) {
	m.subMu.RLock()
	sub, exists := m.subscribers[subID]
	m.subMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("%w: %s", types.ErrSubscriptionNotFound, subID)
	}

	var msgs []*types.Message
	for i := 0; i < batchSize; i++ {
		msg, err := m.queue.Dequeue(ctx, sub.Consumer)
		if err != nil {
			break
		}
		msgs = append(msgs, msg)
	}
	return msgs, nil
}

// Ack 确认消息
func (m *OrderModel) Ack(ctx context.Context, subID string, msgID uint64) error {
	return m.queue.Ack(ctx, msgID)
}

// MoveToDLQ 移动到死信队列
func (m *OrderModel) MoveToDLQ(msg *types.Message, reason string) {
	m.dlMu.Lock()
	defer m.dlMu.Unlock()

	m.deadLetters = append(m.deadLetters, &types.DeadLetter{
		OriginalMsg: msg,
		Reason:      reason,
		MovedAt:     time.Now(),
	})
}

// Close 关闭
func (m *OrderModel) Close() error {
	m.closed.Store(true)

	m.subMu.Lock()
	m.subscribers = make(map[string]*OrderSubscriber)
	m.subMu.Unlock()

	return m.queue.Close()
}

// CloseDedup 关闭去重表
func (m *OrderModel) CloseDedup() {
	if m.dedupRef != nil {
		m.dedupRef.Stop()
	}
}

// ============================================================================
// Mailbox model - 独立游标拉取 (引用计数)
// ============================================================================

// MailboxModel 邮箱模型 - 基于 RefCountedStream
// 引用计数驱动段回收，冷热游标分离，增量快照，至少一次投递
type MailboxModel struct {
	topic     *types.Topic
	refStream *RefCountedStream

	// 游标管理
	cursors  map[string]*types.Cursor
	cursorMu sync.RWMutex

	// 冷游标存储
	coldCursorStore ColdCursorStore

	// 快照管理器
	snapshotManager *SnapshotManager

	closed atomic.Bool
}

// ColdCursorStore 冷游标存储接口
type ColdCursorStore interface {
	Save(cursor *types.Cursor) error
	Load(cursorID string) (*types.Cursor, error)
	Delete(cursorID string) error
}

// NewMailboxModel 创建邮箱模型
func NewMailboxModel(topic *types.Topic, coldStore ColdCursorStore, snapMgr *SnapshotManager) *MailboxModel {
	return &MailboxModel{
		topic:           topic,
		refStream:       NewRefCountedStream(topic.Name),
		cursors:         make(map[string]*types.Cursor),
		coldCursorStore: coldStore,
		snapshotManager: snapMgr,
	}
}

// Publish 发布消息
func (m *MailboxModel) Publish(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	if m.closed.Load() {
		return nil, fmt.Errorf("mailbox model %s is closed", m.topic.Name)
	}

	off, err := m.refStream.Append(ctx, msg)
	if err != nil {
		return nil, err
	}

	return &types.PublishResult{MessageID: off, Success: true}, nil
}

// Subscribe 订阅 (创建独立游标)
func (m *MailboxModel) Subscribe(ctx context.Context, sub *types.Subscription) error {
	m.cursorMu.Lock()
	defer m.cursorMu.Unlock()

	if _, exists := m.cursors[sub.Cursor.ID]; exists {
		return fmt.Errorf("cursor %s already exists", sub.Cursor.ID)
	}

	// 创建游标并绑定到 Stream
	if err := m.refStream.CreateCursor(sub.Cursor.ID); err != nil {
		return err
	}

	m.cursors[sub.Cursor.ID] = sub.Cursor
	return nil
}

// Unsubscribe 取消订阅
func (m *MailboxModel) Unsubscribe(ctx context.Context, subID string) error {
	m.cursorMu.Lock()
	defer m.cursorMu.Unlock()

	delete(m.cursors, subID)
	return nil
}

// Pull 独立游标拉取
func (m *MailboxModel) Pull(ctx context.Context, subID string, batchSize int) ([]*types.Message, error) {
	m.cursorMu.RLock()
	cursor, exists := m.cursors[subID]
	m.cursorMu.RUnlock()

	if !exists {
		// 尝试从冷游标存储加载
		if m.coldCursorStore != nil {
			loaded, err := m.coldCursorStore.Load(subID)
			if err != nil {
				return nil, fmt.Errorf("cursor %s not found", subID)
			}
			cursor = loaded
			// 重新加载到热游标
			m.cursorMu.Lock()
			m.cursors[subID] = cursor
			m.cursorMu.Unlock()
		} else {
			return nil, fmt.Errorf("cursor %s not found", subID)
		}
	}

	cursor.UpdatedAt = time.Now()
	m.snapshotManager.MarkDirty(cursor)

	return m.refStream.Pull(ctx, cursor.ID, batchSize)
}

// Ack 确认消费
func (m *MailboxModel) Ack(ctx context.Context, subID string, msgID uint64) error {
	m.cursorMu.RLock()
	cursor, exists := m.cursors[subID]
	m.cursorMu.RUnlock()

	if !exists {
		return fmt.Errorf("cursor %s not found", subID)
	}

	if err := m.refStream.Ack(ctx, cursor.ID, msgID); err != nil {
		return err
	}

	cursor.Offset = msgID
	cursor.UpdatedAt = time.Now()
	m.snapshotManager.MarkDirty(cursor)

	return nil
}

// ManageCursors 管理冷热游标分离
func (m *MailboxModel) ManageCursors(threshold time.Duration) {
	m.cursorMu.Lock()
	defer m.cursorMu.Unlock()

	for id, cursor := range m.cursors {
		if time.Since(cursor.UpdatedAt) > threshold {
			cursor.IsCold = true
			// 卸载到冷游标存储
			if m.coldCursorStore != nil {
				m.coldCursorStore.Save(cursor)
			}
			delete(m.cursors, id)
		}
	}

	// 段回收
	m.refStream.CollectGarbage()
}

// Close 关闭
func (m *MailboxModel) Close() error {
	m.closed.Store(true)

	m.cursorMu.Lock()
	m.cursors = make(map[string]*types.Cursor)
	m.cursorMu.Unlock()

	return m.refStream.Close()
}

// ============================================================================
// Request model - RPC 双向 ACK (Reply 池 + 超时)
// ============================================================================

// RequestModel RPC 模型 - 基于 Queue + Reply 池 + 时间轮超时
type RequestModel struct {
	topic *types.Topic
	queue *Queue

	// Reply 池
	replyPool *ReplyPool

	// 时间轮
	timingWheel *TimingWheel

	// 幂等去重
	dedup    DedupTableLike
	dedupRef *DedupTable

	closed atomic.Bool
}

// NewRequestModel 创建 RPC 模型
func NewRequestModel(topic *types.Topic, replyPool *ReplyPool, timingWheel *TimingWheel, dedup *DedupTable) *RequestModel {
	m := &RequestModel{
		topic:       topic,
		queue:       NewQueue(topic.Name),
		replyPool:   replyPool,
		timingWheel: timingWheel,
		dedupRef:    dedup,
	}
	if dedup != nil {
		m.dedup = dedup
	}
	return m
}

// SetDedup 设置去重表 (用于测试注入 mock)
func (m *RequestModel) SetDedup(dedup DedupTableLike) {
	m.dedup = dedup
}

// Publish 发布请求
func (m *RequestModel) Publish(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	if m.closed.Load() {
		return nil, fmt.Errorf("request model %s is closed", m.topic.Name)
	}

	// 强制幂等
	if msg.IdempotencyKey == "" {
		return nil, fmt.Errorf("request model requires idempotency key")
	}

	if m.dedup != nil {
		exists, _ := m.dedup.Contains(msg.IdempotencyKey)
		if exists {
			return &types.PublishResult{Success: true}, nil
		}
	}

	off, err := m.queue.Enqueue(ctx, msg)
	if err != nil {
		return nil, err
	}

	if m.dedup != nil {
		m.dedup.Insert(msg.IdempotencyKey)
	}

	return &types.PublishResult{MessageID: off, Success: true}, nil
}

// Request 发起 RPC 请求 (阻塞等待应答)
func (m *RequestModel) Request(ctx context.Context, msg *types.Message, timeout time.Duration) (*types.Message, error) {
	// 从 Reply 池获取槽位
	slot, err := m.replyPool.Acquire(msg.CorrelationID, timeout)
	if err != nil {
		return nil, fmt.Errorf("acquire reply slot: %w", err)
	}
	defer m.replyPool.Release(slot.ID)

	// 发布请求
	_, err = m.Publish(ctx, msg)
	if err != nil {
		return nil, err
	}

	// 设置超时任务
	timeoutTask := m.timingWheel.AddDelay(timeout, func() {
		slot.ResultCh <- nil // nil 表示超时
	})

	defer func() {
		timeoutTask.Callback = nil // 取消回调
	}()

	// 等待应答或超时
	select {
	case reply := <-slot.ResultCh:
		if reply == nil {
			return nil, types.ErrTimeout
		}
		return reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Reply 发送应答
func (m *RequestModel) Reply(ctx context.Context, correlationID string, replyMsg *types.Message) error {
	slot := m.replyPool.Find(correlationID)
	if slot == nil {
		return fmt.Errorf("no pending request for %s", correlationID)
	}

	select {
	case slot.ResultCh <- replyMsg:
	default:
		return fmt.Errorf("reply channel full")
	}

	return nil
}

// Subscribe 订阅
func (m *RequestModel) Subscribe(ctx context.Context, sub *types.Subscription) error {
	return nil
}

// Unsubscribe 取消订阅
func (m *RequestModel) Unsubscribe(ctx context.Context, subID string) error {
	return nil
}

// Pull 拉取请求
func (m *RequestModel) Pull(ctx context.Context, subID string, batchSize int) ([]*types.Message, error) {
	var msgs []*types.Message
	for i := 0; i < batchSize; i++ {
		msg, err := m.queue.Dequeue(ctx, subID)
		if err != nil {
			break
		}
		msgs = append(msgs, msg)
	}
	return msgs, nil
}

// Ack 确认
func (m *RequestModel) Ack(ctx context.Context, subID string, msgID uint64) error {
	return m.queue.Ack(ctx, msgID)
}

// Close 关闭
func (m *RequestModel) Close() error {
	m.closed.Store(true)
	return m.queue.Close()
}

// CloseDedup 关闭去重表
func (m *RequestModel) CloseDedup() {
	if m.dedupRef != nil {
		m.dedupRef.Stop()
	}
}
