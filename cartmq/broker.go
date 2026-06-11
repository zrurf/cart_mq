// Package cartmq Broker 主控制器
// 存储计算一体化架构的核心协调者
// 统一管理网络接入、计算调度、存储引擎三大组件
package cartmq

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zrurf/cart_mq/internal"
	"github.com/zrurf/cart_mq/metrics"
	"github.com/zrurf/cart_mq/network"
	"github.com/zrurf/cart_mq/storage"
	"github.com/zrurf/cart_mq/types"
	"github.com/zrurf/cart_mq/wasm"
)

// ============================================================================
// Broker 核心
// ============================================================================

// Broker CartMQ 消息代理
type Broker struct {
	cfg *Config

	// 三大核心组件
	network *network.QUICServer
	storage *storageEngine
	compute *computeEngine

	// 指标
	metrics *metrics.MetricsCollector
	tracer  *metrics.Tracer

	// Topic 管理
	topics   map[string]*types.Topic
	models   map[string]types.ModelImpl
	topicsMu sync.RWMutex

	// Schema 注册
	schemas map[string]*types.Schema

	// 消息 ID 生成器
	msgIDSeq uint64

	// 生命周期
	ctx     context.Context
	cancel  context.CancelFunc
	running atomic.Bool
	wg      sync.WaitGroup
}

// storageEngine 存储引擎封装
type storageEngine struct {
	wal      *storage.WALManager
	segments *storage.SegmentManager
	tempBuf  *storage.TempWriteBuffer
}

// computeEngine 计算引擎封装
type computeEngine struct {
	compiler    *internal.FunnelCompiler
	executor    *internal.FunnelExecutor
	threeLayer  *internal.ThreeLayerFilter
	headerBldrs map[string]*internal.IndexHeaderBuilder
	wasm        *wasm.WASMRuntime
	scheduler   *Scheduler
}

// Scheduler 调度器封装
type Scheduler struct {
	timingWheel *internal.TimingWheel
	snapshots   *internal.SnapshotManager
	replyPool   *internal.ReplyPool
}

// NewBroker 创建 Broker 实例
func NewBroker(cfg *Config) (*Broker, error) {
	ctx, cancel := context.WithCancel(context.Background())

	b := &Broker{
		cfg:     cfg,
		ctx:     ctx,
		cancel:  cancel,
		topics:  make(map[string]*types.Topic),
		models:  make(map[string]types.ModelImpl),
		schemas: make(map[string]*types.Schema),
		metrics: metrics.NewMetricsCollector(),
		tracer:  metrics.NewTracer(),
	}

	// 初始化存储引擎
	wal, err := storage.NewWALManager(&cfg.WAL)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init WAL: %w", err)
	}

	segments, err := storage.NewSegmentManager(&cfg.DataSegment)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("init segment manager: %w", err)
	}

	tempBuf := storage.NewTempWriteBuffer(cfg.DataSegment.HighWatermarkBytes, cfg.DataSegment.LowWatermarkBytes)

	b.storage = &storageEngine{
		wal:      wal,
		segments: segments,
		tempBuf:  tempBuf,
	}

	// 初始化计算引擎
	compiler := internal.NewFunnelCompiler()
	executor := internal.NewFunnelExecutor(compiler)
	threeLayer := internal.NewThreeLayerFilter(executor)

	wasmRuntime := wasm.NewWASMRuntime(&cfg.WASM)

	timingWheel := internal.NewTimingWheel(&cfg.Scheduler)
	snapshots, _ := internal.NewSnapshotManager(&cfg.Scheduler)

	b.compute = &computeEngine{
		compiler:    compiler,
		executor:    executor,
		threeLayer:  threeLayer,
		headerBldrs: make(map[string]*internal.IndexHeaderBuilder),
		wasm:        wasmRuntime,
		scheduler: &Scheduler{
			timingWheel: timingWheel,
			snapshots:   snapshots,
			replyPool:   internal.NewReplyPool(64),
		},
	}

	// 初始化网络层
	b.network = network.NewQUICServer(cfg.ListenAddr, cfg.MaxStreamsPerConn)

	return b, nil
}

// Start 启动 Broker
func (b *Broker) Start() error {
	if !b.running.CompareAndSwap(false, true) {
		return fmt.Errorf("broker already running")
	}

	// 启动存储引擎
	if err := b.storage.wal.Start(b.ctx); err != nil {
		return fmt.Errorf("start WAL: %w", err)
	}
	if err := b.storage.segments.Start(b.ctx); err != nil {
		return fmt.Errorf("start segment manager: %w", err)
	}

	// 启动计算引擎
	if err := b.compute.wasm.Start(); err != nil {
		return fmt.Errorf("start WASM runtime: %w", err)
	}
	if err := b.compute.scheduler.timingWheel.Start(); err != nil {
		return fmt.Errorf("start timing wheel: %w", err)
	}
	if err := b.compute.scheduler.snapshots.Start(b.ctx); err != nil {
		return fmt.Errorf("start snapshot manager: %w", err)
	}

	// 启动网络层
	if err := b.network.Start(b.ctx, b); err != nil {
		return fmt.Errorf("start QUIC server: %w", err)
	}

	// 启动后台任务
	b.wg.Add(2)
	go b.backgroundMetrics(b.ctx)
	go b.backgroundGC(b.ctx)

	return nil
}

// Stop 优雅停止 Broker
func (b *Broker) Stop() error {
	if !b.running.CompareAndSwap(true, false) {
		return nil
	}

	b.cancel()

	// 停止网络层 (先停止接收)
	b.network.Stop()

	// 等待后台任务
	b.wg.Wait()

	// 停止计算引擎
	b.compute.scheduler.timingWheel.Stop()
	b.compute.scheduler.snapshots.Stop()
	b.compute.wasm.Stop()

	// 停止所有去重表
	b.topicsMu.RLock()
	for _, model := range b.models {
		if orderModel, ok := model.(*internal.OrderModel); ok {
			orderModel.CloseDedup()
		}
		if reqModel, ok := model.(*internal.RequestModel); ok {
			reqModel.CloseDedup()
		}
	}
	b.topicsMu.RUnlock()

	// 停止存储引擎 (先停 WAL 再停 segments，防止回调 goroutine 访问已关闭的段)
	b.storage.wal.Stop()
	time.Sleep(500 * time.Millisecond) // 等待 pending BuildFromWAL goroutines 完成
	b.storage.segments.Stop()

	// 关闭所有模型
	b.topicsMu.Lock()
	for name, model := range b.models {
		model.Close()
		delete(b.models, name)
	}
	b.topicsMu.Unlock()

	return nil
}

// ============================================================================
// network.ConnectionHandler 实现 (QUIC Server 回调)
// ============================================================================

// HandleConnection 处理新连接
func (b *Broker) HandleConnection(ctx context.Context, conn network.Connection) error {
	// 连接级别的处理 (TLS 握手等)
	return nil
}

// HandleStream 处理流
func (b *Broker) HandleStream(ctx context.Context, stream network.QuicStream, streamType int) error {
	switch streamType {
	case network.StreamTypeControl:
		return b.handleControlStream(ctx, stream)
	case network.StreamTypeWALSync:
		return b.handleWALStream(ctx, stream)
	default:
		return b.handleDataStream(ctx, stream)
	}
}

// HandleFrame 处理帧
func (b *Broker) HandleFrame(ctx context.Context, frame *network.Frame) error {
	if !b.running.Load() {
		return types.ErrShuttingDown
	}

	// 启动追踪
	ctx, span := b.tracer.StartSpan(ctx, "handle_frame")
	defer b.tracer.EndSpan(span)

	switch frame.FrameType {
	case network.FrameTypePublish:
		return b.handlePublish(ctx, frame)
	case network.FrameTypeSubscribe:
		return b.handleSubscribe(ctx, frame)
	case network.FrameTypeAck:
		return b.handleAck(ctx, frame)
	case network.FrameTypePull:
		return b.handlePull(ctx, frame)
	case network.FrameTypeFunnelStmt:
		return b.handleFunnel(ctx, frame)
	case network.FrameTypeError:
		return fmt.Errorf("error frame received: %s", string(frame.Payload))
	default:
		return fmt.Errorf("unknown frame type: 0x%02X", frame.FrameType)
	}
}

func (b *Broker) handleControlStream(ctx context.Context, stream network.QuicStream) error {
	// 解析 Funnel DDL/DML 语句
	buf := make([]byte, 4096)
	n, err := stream.Read(buf)
	if err != nil {
		return err
	}

	stmt := string(buf[:n])
	return b.ExecuteFunnel(ctx, stmt)
}

func (b *Broker) handleWALStream(ctx context.Context, stream network.QuicStream) error {
	// WAL 同步流 - 用于 Followers 同步
	return nil
}

func (b *Broker) handleDataStream(ctx context.Context, stream network.QuicStream) error {
	return nil
}

// ============================================================================
// 帧处理
// ============================================================================

func (b *Broker) handlePublish(ctx context.Context, frame *network.Frame) error {
	if !b.running.Load() {
		return types.ErrShuttingDown
	}
	// 从帧 Payload 构建 types.Message
	msg := b.decodePublishPayload(frame.Payload)
	if msg == nil {
		return fmt.Errorf("invalid publish payload")
	}

	// 路由消息
	result, err := b.routeMessage(ctx, msg)
	if err != nil {
		b.metrics.RecordBackpressure(true)
		return err
	}

	if !result.Success {
		return fmt.Errorf("publish rejected: %v", result.Error)
	}

	return nil
}

func (b *Broker) handleSubscribe(ctx context.Context, frame *network.Frame) error {
	// 创建订阅
	topicName := string(frame.Payload)
	if len(topicName) > 256 {
		topicNameBts := frame.Payload
		if len(topicNameBts) > 2 {
			topicLen := int(binary.LittleEndian.Uint16(topicNameBts[:2]))
			topicName = string(topicNameBts[2 : 2+topicLen])
		}
	}

	sub := &types.Subscription{
		ID:        fmt.Sprintf("sub_%d", atomic.AddUint64(&b.msgIDSeq, 1)),
		TopicName: topicName,
		CreatedAt: time.Now(),
	}

	return b.createSubscription(ctx, sub)
}

func (b *Broker) handleAck(ctx context.Context, frame *network.Frame) error {
	payload := frame.Payload
	if len(payload) < 8+2 {
		return fmt.Errorf("invalid ack payload")
	}

	msgID := binary.LittleEndian.Uint64(payload[:8])
	subIDLen := binary.LittleEndian.Uint16(payload[8:])
	if 10+int(subIDLen) > len(payload) {
		return fmt.Errorf("invalid ack payload: subID truncated")
	}
	subID := string(payload[10 : 10+subIDLen])

	return b.Ack(ctx, subID, msgID)
}

func (b *Broker) handlePull(ctx context.Context, frame *network.Frame) error {
	payload := frame.Payload
	if len(payload) < 2 {
		return fmt.Errorf("invalid pull payload")
	}

	subIDLen := binary.LittleEndian.Uint16(payload[:2])
	if 2+int(subIDLen) > len(payload) {
		return fmt.Errorf("invalid pull payload: subID truncated")
	}
	subID := string(payload[2 : 2+subIDLen])
	batchSize := 10
	if len(payload) > 2+int(subIDLen)+4 {
		batchSize = int(binary.LittleEndian.Uint32(payload[2+int(subIDLen):]))
	}

	_, err := b.Pull(ctx, subID, batchSize)
	return err
}

func (b *Broker) handleFunnel(ctx context.Context, frame *network.Frame) error {
	stmt := string(frame.Payload)
	return b.ExecuteFunnel(ctx, stmt)
}

// ============================================================================
// 核心路由逻辑
// ============================================================================

// routeMessage 路由消息 (两阶段阈值分离式 WAL 协议)
func (b *Broker) routeMessage(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	// 1. 检查 Topic 是否存在
	b.topicsMu.RLock()
	topic, exists := b.topics[msg.TopicName]
	model, modelExists := b.models[msg.TopicName]
	b.topicsMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("topic %s not found", msg.TopicName)
	}

	// 2. 提取索引头部
	if builder, ok := b.compute.headerBldrs[msg.TopicName]; ok {
		msg.IndexHeader = builder.Build(msg)
	}

	// 3. 大小消息判断与写入
	if msg.IsLarge() {
		// 大消息: 检查背压水位
		if err := b.storage.tempBuf.WaitIfOverHighWater(ctx, int64(msg.PayloadSize)); err != nil {
			b.metrics.RecordBackpressure(true)
			return nil, fmt.Errorf("backpressure: %w", err)
		}
		b.metrics.RecordBackpressure(false)

		// WAL 写入元数据意图
		if _, err := b.storage.wal.AppendWithCallback(msg, func(err error) {
			if err != nil {
				return
			}
			// WAL 刷盘成功后，写入 Data Segment (回调已由 WAL group commit 异步执行)
			b.storage.segments.BuildFromWAL(msg.TopicName, msg)
			b.storage.tempBuf.Release(int64(msg.PayloadSize))
		}); err != nil {
			return nil, err
		}
	} else {
		// 小消息: 直接写入 WAL
		if _, err := b.storage.wal.AppendWithCallback(msg, func(err error) {
			if err != nil {
				return
			}
			// WAL 刷盘成功后异步构建 Data Segment (回调已由 WAL group commit 异步执行)
			b.storage.segments.BuildFromWAL(msg.TopicName, msg)
		}); err != nil {
			return nil, err
		}
	}

	// 4. 执行管线 (如果有)
	if topic.Pipelines != nil && len(topic.Pipelines) > 0 {
		plResult, err := b.compute.executor.ExecutePipeline(msg.TopicName, msg)
		if err == nil && plResult.NeedsTransform {
			// 提交到 WASM 批处理
			resultCh := b.compute.wasm.Transform(msg.ID, msg.Payload, plResult.WasmFile)
			go func() {
				result := <-resultCh
				if result.Error == nil {
					msg.Envelope = result.Output
				}
			}()
		}
	}

	// 5. 通过模型发布
	if modelExists {
		return model.Publish(ctx, msg)
	}

	return &types.PublishResult{Success: true}, nil
}

// ============================================================================
// 公共 API
// ============================================================================

// CreateTopic 创建 Topic
func (b *Broker) CreateTopic(topic *types.Topic) error {
	b.topicsMu.Lock()
	defer b.topicsMu.Unlock()

	if _, exists := b.topics[topic.Name]; exists {
		return types.ErrTopicAlreadyExists
	}

	topic.CreatedAt = time.Now()
	b.topics[topic.Name] = topic

	// 构建索引头部模板
	if topic.Schema != nil && len(topic.IndexedBy) > 0 {
		builder := internal.NewIndexHeaderBuilder(topic.Schema, topic.IndexedBy)
		b.compute.headerBldrs[topic.Name] = builder
	}

	// 注册到编译器
	b.compute.compiler.RegisterTopic(topic)
	b.compute.threeLayer.RegisterTopic(topic.Name)

	// 创建模型实例
	model, err := b.createModelForTopic(topic)
	if err != nil {
		delete(b.topics, topic.Name)
		return err
	}
	b.models[topic.Name] = model

	return nil
}

// ExecuteFunnel 执行 Funnel DSL 语句
func (b *Broker) ExecuteFunnel(ctx context.Context, stmt string) error {
	lexer := internal.NewLexer(stmt)
	tokens, lexErrors := lexer.Scan()
	if len(lexErrors) > 0 {
		return fmt.Errorf("lexer errors: %v", lexErrors)
	}

	parser := internal.NewParser(tokens)
	ast, parseErrors := parser.Parse()
	if len(parseErrors) > 0 {
		return fmt.Errorf("parser errors: %v", parseErrors)
	}

	for _, node := range ast {
		switch n := node.(type) {
		case *internal.CreateTopicStmt:
			topic := &types.Topic{
				Name:      n.Name,
				Model:     parseModelType(n.Model),
				IndexedBy: n.Indexed,
			}
			if n.Schema != "" {
				topic.Schema = &types.Schema{Name: n.Schema}
			} else if len(n.Fields) > 0 {
				topic.Schema = &types.Schema{Name: n.Name + "_schema", Fields: n.Fields}
			}
			if err := b.CreateTopic(topic); err != nil {
				return err
			}

		case *internal.CreateSchemaStmt:
			schema := &types.Schema{Name: n.Name, Fields: n.Fields}
			b.RegisterSchema(schema)

		case *internal.PublishStmt:
			msg := &types.Message{
				TopicName:      n.Topic,
				IdempotencyKey: n.IdempotencyKey,
				RouteKey:       n.RouteTo,
				Payload:        []byte(n.Payload),
				PayloadSize:    len(n.Payload),
			}
			if n.Delay != nil && n.Delay.IsAfter {
				switch n.Delay.Unit {
				case "SECONDS":
					msg.DeliverAfter = time.Duration(n.Delay.Amount) * time.Second
				case "MINUTES":
					msg.DeliverAfter = time.Duration(n.Delay.Amount) * time.Minute
				}
			}
			if _, err := b.Publish(ctx, msg); err != nil {
				return err
			}

		case *internal.PipelineStmt:
			pipeline := &types.Pipeline{
				Name:  n.Name,
				Topic: n.Topic,
				Steps: n.Steps,
			}
			b.RegisterPipeline(n.Topic, pipeline)
		}
	}

	return nil
}

// Publish 发布消息
func (b *Broker) Publish(ctx context.Context, msg *types.Message) (*types.PublishResult, error) {
	if !b.running.Load() {
		return nil, types.ErrShuttingDown
	}

	msg.ID = atomic.AddUint64(&b.msgIDSeq, 1)
	msg.Timestamp = time.Now()

	return b.routeMessage(ctx, msg)
}

// Subscribe 订阅 Topic
func (b *Broker) Subscribe(ctx context.Context, sub *types.Subscription) error {
	if !b.running.Load() {
		return types.ErrShuttingDown
	}
	return b.createSubscription(ctx, sub)
}

// Pull 拉取消息
func (b *Broker) Pull(ctx context.Context, subID string, batchSize int) ([]*types.Message, error) {
	if !b.running.Load() {
		return nil, types.ErrShuttingDown
	}

	b.topicsMu.RLock()
	defer b.topicsMu.RUnlock()

	// 遍历所有模型查找包含此订阅的模型
	for _, model := range b.models {
		msgs, err := model.Pull(ctx, subID, batchSize)
		if err == nil {
			return msgs, nil
		}
		// 如果不是"找不到订阅"错误，直接返回
		if !errors.Is(err, types.ErrSubscriptionNotFound) {
			return msgs, err
		}
		// 否则继续查找下一个模型
	}

	return nil, types.ErrSubscriptionNotFound
}

// Ack 确认消息
func (b *Broker) Ack(ctx context.Context, subID string, msgID uint64) error {
	if !b.running.Load() {
		return types.ErrShuttingDown
	}

	b.topicsMu.RLock()
	defer b.topicsMu.RUnlock()

	// 查找包含此订阅的模型
	for _, model := range b.models {
		if err := model.Ack(ctx, subID, msgID); err == nil {
			return nil
		}
	}

	return types.ErrSubscriptionNotFound
}

// createSubscription 创建订阅
func (b *Broker) createSubscription(ctx context.Context, sub *types.Subscription) error {
	b.topicsMu.RLock()
	model, exists := b.models[sub.TopicName]
	b.topicsMu.RUnlock()

	if !exists {
		return types.ErrTopicNotFound
	}

	return model.Subscribe(ctx, sub)
}

// createModelForTopic 根据 Topic 配置创建模型实例
func (b *Broker) createModelForTopic(topic *types.Topic) (types.ModelImpl, error) {
	switch topic.Model {
	case types.ModelLog:
		return internal.NewLogModel(topic), nil
	case types.ModelBroadcast:
		return internal.NewBroadcastModel(topic), nil
	case types.ModelOrder:
		dedup, err := internal.NewDedupTable(&b.cfg.Dedup)
		if err != nil {
			return nil, err
		}
		dedup.Start()
		return internal.NewOrderModel(topic, dedup), nil
	case types.ModelMailbox:
		return internal.NewMailboxModel(topic, nil, b.compute.scheduler.snapshots), nil
	case types.ModelRequest:
		dedup, err := internal.NewDedupTable(&b.cfg.Dedup)
		if err != nil {
			return nil, err
		}
		dedup.Start()
		return internal.NewRequestModel(topic, b.compute.scheduler.replyPool, b.compute.scheduler.timingWheel, dedup), nil
	default:
		return nil, fmt.Errorf("unknown model type: %d", topic.Model)
	}
}

// ============================================================================
// Schema 和 Pipeline 注册
// ============================================================================

// RegisterSchema 注册 Schema
func (b *Broker) RegisterSchema(schema *types.Schema) {
	b.schemas[schema.Name] = schema
	b.compute.compiler.RegisterSchema(schema)
}

// RegisterPipeline 注册 Pipeline
func (b *Broker) RegisterPipeline(topicName string, pipeline *types.Pipeline) {
	b.topicsMu.Lock()
	defer b.topicsMu.Unlock()

	if topic, exists := b.topics[topicName]; exists {
		topic.Pipelines = append(topic.Pipelines, pipeline)
	}

	b.compute.executor.RegisterPipeline(topicName, pipeline)
}

// ============================================================================
// 辅助方法
// ============================================================================

func (b *Broker) decodePublishPayload(payload []byte) *types.Message {
	// 简化解码
	if len(payload) < 2 {
		return nil
	}

	off := 0
	topicLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	if off+topicLen > len(payload) {
		return nil
	}
	topic := string(payload[off : off+topicLen])
	off += topicLen

	keyLen := int(binary.LittleEndian.Uint16(payload[off:]))
	off += 2
	var idempotencyKey string
	if keyLen > 0 && off+keyLen <= len(payload) {
		idempotencyKey = string(payload[off : off+keyLen])
		off += keyLen
	}

	data := payload[off:]

	return &types.Message{
		TopicName:      topic,
		IdempotencyKey: idempotencyKey,
		Payload:        data,
		PayloadSize:    len(data),
	}
}

// ============================================================================
// 后台任务
// ============================================================================

func (b *Broker) backgroundMetrics(ctx context.Context) {
	defer b.wg.Done()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stats := b.storage.wal.Stats()
			b.metrics.RecordWALBytesPerSec(int64(stats.BytesWritten) / 5)
			b.metrics.RecordWALGroupCommitLatency(int64(stats.CommitCount))
		}
	}
}

func (b *Broker) backgroundGC(ctx context.Context) {
	defer b.wg.Done()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Mailbox 段回收
			for _, model := range b.models {
				if mb, ok := model.(*internal.MailboxModel); ok {
					mb.ManageCursors(b.cfg.Mailbox.ColdCursorThreshold)
				}
			}
		}
	}
}

func parseModelType(s string) types.Model {
	switch s {
	case "Log":
		return types.ModelLog
	case "Broadcast":
		return types.ModelBroadcast
	case "Order":
		return types.ModelOrder
	case "Mailbox":
		return types.ModelMailbox
	case "Request":
		return types.ModelRequest
	default:
		return types.ModelLog
	}
}
