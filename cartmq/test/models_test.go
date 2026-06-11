package test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zrurf/cart_mq/internal"
	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Test Helpers
// ============================================================================

func newTestSnapshotManager(tb testing.TB) *internal.SnapshotManager {
	cfg := &types.SchedulerConfig{
		SnapshotDir:      tb.TempDir(),
		SnapshotInterval: 10 * time.Second,
	}
	snapMgr, err := internal.NewSnapshotManager(cfg)
	if err != nil {
		tb.Fatalf("NewSnapshotManager failed: %v", err)
	}
	return snapMgr
}

func newTestTopic(name string, m types.Model) *types.Topic {
	return &types.Topic{
		Name:  name,
		Model: m,
	}
}

func newTestMessage(topicName string, payload []byte) *types.Message {
	return &types.Message{
		TopicName: topicName,
		Payload:   payload,
		Timestamp: time.Now(),
	}
}

func newTestSubscription(id, topicName string) *types.Subscription {
	return &types.Subscription{
		ID:        id,
		TopicName: topicName,
		Cursor: &types.Cursor{
			ID:     id,
			Offset: 0,
		},
		Metadata:  map[string]string{"consumer": id},
		CreatedAt: time.Now(),
	}
}

// ============================================================================
// Log Model Tests
// ============================================================================

func TestLogModel_PublishSubscribe(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_log", types.ModelLog)
	model := internal.NewLogModel(topic)
	defer model.Close()

	// Subscribe
	sub := newTestSubscription("sub_1", topic.Name)
	if err := model.Subscribe(ctx, sub); err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	// Publish
	msg := newTestMessage("key_1", []byte("hello log"))
	result, err := model.Publish(ctx, msg)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if !result.Success {
		t.Error("Publish result should be successful")
	}

	// Pull
	msgs, err := model.Pull(ctx, "sub_1", 10)
	if err != nil {
		t.Fatalf("Pull failed: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if string(msgs[0].Payload) != "hello log" {
		t.Errorf("expected 'hello log', got %s", string(msgs[0].Payload))
	}
}

func TestLogModel_MultipleSubscribers(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_log_multi", types.ModelLog)
	model := internal.NewLogModel(topic)
	defer model.Close()

	// Multiple subscribers
	for i := 0; i < 3; i++ {
		sub := newTestSubscription(fmt.Sprintf("sub_%d", i), topic.Name)
		if err := model.Subscribe(ctx, sub); err != nil {
			t.Fatalf("Subscribe %d failed: %v", i, err)
		}
	}

	// Publish one message — all subscribers should receive it
	msg := newTestMessage("broadcast_key", []byte("broadcast msg"))
	model.Publish(ctx, msg)

	// Each subscriber should get the message
	for i := 0; i < 3; i++ {
		msgs, err := model.Pull(ctx, fmt.Sprintf("sub_%d", i), 10)
		if err != nil {
			t.Fatalf("Pull sub_%d failed: %v", i, err)
		}
		if len(msgs) != 1 {
			t.Errorf("sub_%d: expected 1 message, got %d", i, len(msgs))
		}
	}
}

func TestLogModel_Unsubscribe(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_log_unsub", types.ModelLog)
	model := internal.NewLogModel(topic)
	defer model.Close()

	sub := newTestSubscription("sub_1", topic.Name)
	model.Subscribe(ctx, sub)

	// Unsubscribe
	if err := model.Unsubscribe(ctx, "sub_1"); err != nil {
		t.Fatalf("Unsubscribe failed: %v", err)
	}

	// Pull after unsubscribe should fail
	_, err := model.Pull(ctx, "sub_1", 10)
	if err == nil {
		t.Error("Pull after unsubscribe should fail")
	}
}

func TestLogModel_AckIsNoop(t *testing.T) {
	model := internal.NewLogModel(newTestTopic("test_log_ack", types.ModelLog))
	defer model.Close()

	// Log model Ack should be a no-op
	if err := model.Ack(context.Background(), "sub_1", 1); err != nil {
		t.Errorf("Log Ack should be noop, got error: %v", err)
	}
}

func TestLogModel_Close(t *testing.T) {
	ctx := context.Background()
	model := internal.NewLogModel(newTestTopic("test_log_close", types.ModelLog))

	sub := newTestSubscription("sub_1", "test_log_close")
	model.Subscribe(ctx, sub)

	if err := model.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Publish after close should fail
	_, err := model.Publish(ctx, newTestMessage("k", []byte("v")))
	if err == nil {
		t.Error("Publish after close should fail")
	}
}

// ============================================================================
// Broadcast Model Tests
// ============================================================================

func TestBroadcastModel_PublishSubscribe(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_broadcast", types.ModelBroadcast)
	model := internal.NewBroadcastModel(topic)
	defer model.Close()

	sub := newTestSubscription("sub_1", topic.Name)
	if err := model.Subscribe(ctx, sub); err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	msg := newTestMessage("key_1", []byte("hello broadcast"))
	result, err := model.Publish(ctx, msg)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if !result.Success {
		t.Error("Publish result should be successful")
	}

	msgs, err := model.Pull(ctx, "sub_1", 10)
	if err != nil {
		t.Fatalf("Pull failed: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
}

func TestBroadcastModel_MultipleSubscribers(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_bc_multi", types.ModelBroadcast)
	model := internal.NewBroadcastModel(topic)
	defer model.Close()

	for i := 0; i < 5; i++ {
		sub := newTestSubscription(fmt.Sprintf("sub_%d", i), topic.Name)
		model.Subscribe(ctx, sub)
	}

	msg := newTestMessage("bc_key", []byte("bc msg"))
	model.Publish(ctx, msg)

	for i := 0; i < 5; i++ {
		msgs, err := model.Pull(ctx, fmt.Sprintf("sub_%d", i), 10)
		if err != nil {
			t.Fatalf("Pull sub_%d failed: %v", i, err)
		}
		if len(msgs) != 1 {
			t.Errorf("sub_%d: expected 1 message, got %d", i, len(msgs))
		}
	}
}

func TestBroadcastModel_Unsubscribe(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_bc_unsub", types.ModelBroadcast)
	model := internal.NewBroadcastModel(topic)
	defer model.Close()

	sub := newTestSubscription("sub_1", topic.Name)
	model.Subscribe(ctx, sub)
	model.Unsubscribe(ctx, "sub_1")

	_, err := model.Pull(ctx, "sub_1", 10)
	if err == nil {
		t.Error("Pull after unsubscribe should fail")
	}
}

// ============================================================================
// Order Model Tests
// ============================================================================

type mockDedup struct {
	mu   sync.Mutex
	keys map[string]bool
}

func newMockDedup() *mockDedup {
	return &mockDedup{keys: make(map[string]bool)}
}

func (d *mockDedup) Contains(key string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.keys[key], nil
}

func (d *mockDedup) Insert(key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.keys[key] = true
	return nil
}

func TestOrderModel_PublishConsume(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_order", types.ModelOrder)
	model := internal.NewOrderModel(topic, nil) // nil dedup - uses mock internally
	defer model.Close()

	// Inject mock dedup for testing
	mockDed := newMockDedup()
	model.SetDedup(mockDed)

	sub := newTestSubscription("sub_1", topic.Name)
	model.Subscribe(ctx, sub)

	// Publish with idempotency key
	msg := newTestMessage("order_1", []byte("order data"))
	msg.IdempotencyKey = "idem_001"
	result, err := model.Publish(ctx, msg)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if !result.Success {
		t.Error("Publish should succeed")
	}

	// Competitive consumption
	msgs, err := model.Pull(ctx, "sub_1", 10)
	if err != nil {
		t.Fatalf("Pull failed: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	if msgs[0].IdempotencyKey != "idem_001" {
		t.Errorf("expected idem_001, got %s", msgs[0].IdempotencyKey)
	}
}

func TestOrderModel_Idempotency(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_order_idem", types.ModelOrder)
	model := internal.NewOrderModel(topic, nil)
	defer model.Close()

	mockDed := newMockDedup()
	model.SetDedup(mockDed)

	sub := newTestSubscription("sub_1", topic.Name)
	model.Subscribe(ctx, sub)

	msg := newTestMessage("order_1", []byte("data"))
	msg.IdempotencyKey = "idem_002"

	// First publish
	result1, err := model.Publish(ctx, msg)
	if err != nil {
		t.Fatalf("First publish failed: %v", err)
	}
	if !result1.Success {
		t.Error("First publish should succeed")
	}

	// Second publish with same idempotency key — should be idempotent
	result2, err := model.Publish(ctx, msg)
	if err != nil {
		t.Fatalf("Second publish failed: %v", err)
	}
	if !result2.Success {
		t.Error("Second publish should be idempotent and succeed")
	}

	// Only one message should be consumed
	msgs, _ := model.Pull(ctx, "sub_1", 10)
	if len(msgs) != 1 {
		t.Errorf("expected 1 message due to idempotency, got %d", len(msgs))
	}
}

func TestOrderModel_RequiresIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_order_no_key", types.ModelOrder)
	model := internal.NewOrderModel(topic, nil)
	defer model.Close()

	msg := newTestMessage("order_1", []byte("data"))
	// No IdempotencyKey

	_, err := model.Publish(ctx, msg)
	if err == nil {
		t.Error("Publish without idempotency key should fail")
	}
}

func TestOrderModel_Ack(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_order_ack", types.ModelOrder)
	model := internal.NewOrderModel(topic, nil)
	model.SetDedup(newMockDedup())
	defer model.Close()

	sub := newTestSubscription("sub_1", topic.Name)
	model.Subscribe(ctx, sub)

	msg := newTestMessage("order_1", []byte("data"))
	msg.IdempotencyKey = "idem_003"
	result, _ := model.Publish(ctx, msg)

	if err := model.Ack(ctx, "sub_1", result.MessageID); err != nil {
		t.Errorf("Ack failed: %v", err)
	}
}

func TestOrderModel_MoveToDLQ(t *testing.T) {
	topic := newTestTopic("test_order_dlq", types.ModelOrder)
	model := internal.NewOrderModel(topic, nil)
	defer model.Close()

	msg := newTestMessage("bad_order", []byte("bad data"))
	model.MoveToDLQ(msg, "validation failed")

	// Verify the operation does not panic (internal fields, cannot inspect easily)
}

// ============================================================================
// Mailbox Model Tests
// ============================================================================

func TestMailboxModel_PublishSubscribe(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_mailbox", types.ModelMailbox)

	snapCfg := &types.SchedulerConfig{
		SnapshotDir:      t.TempDir(),
		SnapshotInterval: 10 * time.Second,
	}
	snapMgr, err := internal.NewSnapshotManager(snapCfg)
	if err != nil {
		t.Fatalf("NewSnapshotManager failed: %v", err)
	}

	model := internal.NewMailboxModel(topic, nil, snapMgr)
	defer model.Close()

	sub := newTestSubscription("sub_1", topic.Name)
	sub.Cursor = &types.Cursor{ID: "sub_1", Offset: 0}
	if err := model.Subscribe(ctx, sub); err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	msg := newTestMessage("mail_1", []byte("mail data"))
	result, err := model.Publish(ctx, msg)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if !result.Success {
		t.Error("Publish should succeed")
	}
	_ = result

	msgs, err := model.Pull(ctx, "sub_1", 10)
	if err != nil {
		t.Fatalf("Pull failed: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
}

func TestMailboxModel_IndependentCursors(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_mailbox_indep", types.ModelMailbox)
	model := internal.NewMailboxModel(topic, nil, newTestSnapshotManager(t))
	defer model.Close()

	// Two independent subscribers
	sub1 := newTestSubscription("cursor_1", topic.Name)
	sub1.Cursor = &types.Cursor{ID: "cursor_1", Offset: 0}
	model.Subscribe(ctx, sub1)

	sub2 := newTestSubscription("cursor_2", topic.Name)
	sub2.Cursor = &types.Cursor{ID: "cursor_2", Offset: 0}
	model.Subscribe(ctx, sub2)

	// Publish messages
	for i := 0; i < 5; i++ {
		msg := newTestMessage(fmt.Sprintf("mail_%d", i), []byte(fmt.Sprintf("data_%d", i)))
		model.Publish(ctx, msg)
	}

	// Subscribers pull independently
	msgs1, _ := model.Pull(ctx, "cursor_1", 3)
	msgs2, _ := model.Pull(ctx, "cursor_2", 5)

	if len(msgs1) != 3 {
		t.Errorf("cursor_1: expected 3 messages, got %d", len(msgs1))
	}
	if len(msgs2) != 5 {
		t.Errorf("cursor_2: expected 5 messages, got %d", len(msgs2))
	}
}

func TestMailboxModel_Ack(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_mailbox_ack", types.ModelMailbox)
	model := internal.NewMailboxModel(topic, nil, newTestSnapshotManager(t))
	defer model.Close()

	sub := newTestSubscription("sub_1", topic.Name)
	sub.Cursor = &types.Cursor{ID: "sub_1", Offset: 0}
	model.Subscribe(ctx, sub)

	msg := newTestMessage("mail_ack", []byte("ack data"))
	result, _ := model.Publish(ctx, msg)

	if err := model.Ack(ctx, "sub_1", result.MessageID); err != nil {
		t.Errorf("Ack failed: %v", err)
	}
}

// ============================================================================
// Request Model Tests
// ============================================================================

func TestRequestModel_PublishSubscribe(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_request", types.ModelRequest)

	cfg := &types.SchedulerConfig{
		TWheelTickMs:     10,
		TWheelSlotsL1:    100,
		TWheelSlotsL2:    60,
		TWheelSlotsL3:    60,
		SnapshotDir:      t.TempDir(),
		SnapshotInterval: 10 * time.Second,
	}
	tw := internal.NewTimingWheel(cfg)
	tw.Start()
	defer tw.Stop()

	rp := internal.NewReplyPool(128)
	model := internal.NewRequestModel(topic, rp, tw, nil)
	defer model.Close()

	sub := newTestSubscription("sub_1", topic.Name)
	sub.Metadata = map[string]string{"consumer": "sub_1"}
	model.Subscribe(ctx, sub)

	msg := newTestMessage("req_1", []byte("request data"))
	msg.IdempotencyKey = "req_idem_001"
	msg.CorrelationID = "corr_001"
	result, err := model.Publish(ctx, msg)
	if err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if !result.Success {
		t.Error("Publish should succeed")
	}

	msgs, err := model.Pull(ctx, "sub_1", 10)
	if err != nil {
		t.Fatalf("Pull failed: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
}

func TestRequestModel_RequestReply(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_request_rpc", types.ModelRequest)

	cfg := &types.SchedulerConfig{
		TWheelTickMs:     10,
		TWheelSlotsL1:    100,
		TWheelSlotsL2:    60,
		TWheelSlotsL3:    60,
		SnapshotDir:      t.TempDir(),
		SnapshotInterval: 10 * time.Second,
	}
	tw := internal.NewTimingWheel(cfg)
	tw.Start()
	defer tw.Stop()

	rp := internal.NewReplyPool(128)
	model := internal.NewRequestModel(topic, rp, tw, nil)
	defer model.Close()

	// Request message
	reqMsg := newTestMessage("req_1", []byte("ping"))
	reqMsg.IdempotencyKey = "rpc_idem_001"
	reqMsg.CorrelationID = "corr_req_001"

	// Initiate RPC request
	reply, err := model.Request(ctx, reqMsg, 1*time.Second)
	if err != nil {
		// Timeout is expected when no consumer is available
		if !errors.Is(err, types.ErrTimeout) {
			t.Fatalf("Request failed with unexpected error: %v", err)
		}
	}
	_ = reply
}

func TestRequestModel_Idempotency(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_request_idem", types.ModelRequest)

	cfg := &types.SchedulerConfig{
		TWheelTickMs:     10,
		TWheelSlotsL1:    100,
		TWheelSlotsL2:    60,
		TWheelSlotsL3:    60,
		SnapshotDir:      t.TempDir(),
		SnapshotInterval: 10 * time.Second,
	}
	tw := internal.NewTimingWheel(cfg)
	tw.Start()
	defer tw.Stop()

	rp := internal.NewReplyPool(128)
	model := internal.NewRequestModel(topic, rp, tw, nil)
	model.SetDedup(newMockDedup())
	defer model.Close()

	msg := newTestMessage("req_1", []byte("data"))
	msg.IdempotencyKey = "req_idem_002"

	result1, _ := model.Publish(ctx, msg)
	result2, _ := model.Publish(ctx, msg)

	if !result1.Success || !result2.Success {
		t.Error("Both publishes should succeed (idempotent)")
	}
}

// ============================================================================
// Competitive Consumption Test (Order Model)
// ============================================================================

func TestOrderModel_CompetitiveConsumption(t *testing.T) {
	ctx := context.Background()
	topic := newTestTopic("test_order_compete", types.ModelOrder)
	model := internal.NewOrderModel(topic, nil)
	model.SetDedup(newMockDedup())
	defer model.Close()

	// Two consumers subscribed to the same Topic
	sub1 := newTestSubscription("consumer_1", topic.Name)
	sub1.Metadata = map[string]string{"consumer": "consumer_1"}
	model.Subscribe(ctx, sub1)

	sub2 := newTestSubscription("consumer_2", topic.Name)
	sub2.Metadata = map[string]string{"consumer": "consumer_2"}
	model.Subscribe(ctx, sub2)

	// Publish 10 messages
	for i := 0; i < 10; i++ {
		msg := newTestMessage(fmt.Sprintf("order_%d", i), []byte(fmt.Sprintf("data_%d", i)))
		msg.IdempotencyKey = fmt.Sprintf("compete_idem_%d", i)
		model.Publish(ctx, msg)
	}

	// Two consumers compete (each pulls independently)
	var consumed1, consumed2 int32
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		msgs, _ := model.Pull(ctx, "consumer_1", 100)
		atomic.AddInt32(&consumed1, int32(len(msgs)))
	}()

	go func() {
		defer wg.Done()
		msgs, _ := model.Pull(ctx, "consumer_2", 100)
		atomic.AddInt32(&consumed2, int32(len(msgs)))
	}()

	wg.Wait()

	total := atomic.LoadInt32(&consumed1) + atomic.LoadInt32(&consumed2)
	if total > 10 {
		t.Errorf("total consumed %d exceeds published 10", total)
	}
	t.Logf("Consumer 1 consumed: %d, Consumer 2 consumed: %d, Total: %d", consumed1, consumed2, total)
}

// ============================================================================
// Benchmark Tests (moved to test/benchmark_test.go)
// ============================================================================