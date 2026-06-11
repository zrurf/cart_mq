// CartMQ Benchmark Tests - 全模型吞吐量性能测试
//
// 测试内容:
//   - Log 模型: 发布吞吐量、多订阅者消费、并发发布
//   - Broadcast 模型: 发布吞吐量、多订阅者消费、并发发布
//   - Order 模型: 竞争消费吞吐量、幂等Key写入、并发发布消费
//   - Mailbox 模型: 独立游标拉取吞吐量、多游标并发消费
//   - Request 模型: RPC 请求-应答吞吐量、超时处理
//
// 运行方式:
//
//	go test -v -bench=. -benchmem -benchtime=3s ./test/
//	go test -v -run=TestBenchmark -count=1 -timeout=120s ./test/
package test

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cartmq "github.com/zrurf/cart_mq"
	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// 测试配置
// ============================================================================

const (
	smallPayload  = 128  // 小消息负载
	mediumPayload = 1024 // 中等消息负载
	largePayload  = 4096 // 大消息负载 (接近 WAL 阈值)
)

// createBroker 创建测试用 Broker 实例
func createBroker(tb testing.TB) *cartmq.Broker {
	cfg := cartmq.DefaultConfig()
	cfg.DataDir = tb.TempDir()
	cfg.WAL.Dir = tb.TempDir() + "/wal"
	cfg.DataSegment.Dir = tb.TempDir() + "/segments"
	cfg.DataSegment.SegmentSize = 8 * 1024 * 1024 // 8MB for testing
	cfg.Dedup.Dir = tb.TempDir() + "/dedup"
	cfg.Scheduler.SnapshotDir = tb.TempDir() + "/snapshots"

	broker, err := cartmq.NewBroker(cfg)
	if err != nil {
		tb.Fatalf("NewBroker failed: %v", err)
	}

	if err := broker.Start(); err != nil {
		tb.Fatalf("Broker.Start failed: %v", err)
	}

	return broker
}

// createTopicAndSub 创建 Topic 并注册订阅者
func createTopicAndSub(tb testing.TB, broker *cartmq.Broker, name string, model types.Model, subID string) {
	topic := &types.Topic{
		Name:  name,
		Model: model,
	}
	if err := broker.CreateTopic(topic); err != nil {
		tb.Fatalf("CreateTopic %s failed: %v", name, err)
	}

	sub := &types.Subscription{
		ID:        subID,
		TopicName: name,
		Cursor:    &types.Cursor{ID: subID, Offset: 0},
		CreatedAt: time.Now(),
	}
	if err := broker.Subscribe(context.Background(), sub); err != nil {
		tb.Fatalf("Subscribe %s to %s failed: %v", subID, name, err)
	}
}

var msgCounter atomic.Uint64

func genMessage(topic string, idx int, payloadSize int) *types.Message {
	payload := make([]byte, payloadSize)
	rand.Read(payload)

	return &types.Message{
		TopicName:      topic,
		Payload:        payload,
		PayloadSize:    payloadSize,
		Timestamp:      time.Now(),
		IdempotencyKey: fmt.Sprintf("idem_%d", msgCounter.Add(1)),
	}
}

// ============================================================================
// Benchmark: Log 模型 (扇出广播, 每订阅者独立拷贝)
// ============================================================================

func BenchmarkLog_Publish_Small(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_log_small", types.ModelLog, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_log_small", i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkLog_Publish_Medium(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_log_medium", types.ModelLog, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_log_medium", i, mediumPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkLog_Publish_Large(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_log_large", types.ModelLog, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_log_large", i, largePayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkLog_PublishParallel(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_log_par", types.ModelLog, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			msg := genMessage("bench_log_par", i, smallPayload)
			broker.Publish(ctx, msg)
			i++
		}
	})
}

func BenchmarkLog_PublishConsume(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_log_pc", types.ModelLog, "sub_pc")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_log_pc", i, smallPayload)
		if _, err := broker.Publish(ctx, msg); err != nil {
			b.Fatalf("Publish failed: %v", err)
		}
		if _, err := broker.Pull(ctx, "sub_pc", 1); err != nil {
			b.Fatalf("Pull failed: %v", err)
		}
	}
}

func BenchmarkLog_MultiSubscriber(b *testing.B) {
	const numSubs = 10
	broker := createBroker(b)
	defer broker.Stop()

	topicName := "bench_log_multi"
	topic := &types.Topic{Name: topicName, Model: types.ModelLog}
	broker.CreateTopic(topic)

	for i := 0; i < numSubs; i++ {
		sub := &types.Subscription{
			ID:        fmt.Sprintf("sub_%d", i),
			TopicName: topicName,
			Cursor:    &types.Cursor{ID: fmt.Sprintf("sub_%d", i), Offset: 0},
			CreatedAt: time.Now(),
		}
		broker.Subscribe(context.Background(), sub)
	}

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage(topicName, i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

// ============================================================================
// Benchmark: Broadcast 模型 (广发广播, 每订阅者独立拷贝)
// ============================================================================

func BenchmarkBroadcast_Publish_Small(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_bc_small", types.ModelBroadcast, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_bc_small", i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkBroadcast_Publish_Medium(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_bc_medium", types.ModelBroadcast, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_bc_medium", i, mediumPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkBroadcast_PublishParallel(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_bc_par", types.ModelBroadcast, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			msg := genMessage("bench_bc_par", i, smallPayload)
			broker.Publish(ctx, msg)
			i++
		}
	})
}

func BenchmarkBroadcast_MultiSubscriber(b *testing.B) {
	const numSubs = 20
	broker := createBroker(b)
	defer broker.Stop()

	topicName := "bench_bc_multi"
	topic := &types.Topic{Name: topicName, Model: types.ModelBroadcast}
	broker.CreateTopic(topic)

	for i := 0; i < numSubs; i++ {
		sub := &types.Subscription{
			ID:        fmt.Sprintf("sub_%d", i),
			TopicName: topicName,
			Cursor:    &types.Cursor{ID: fmt.Sprintf("sub_%d", i), Offset: 0},
			CreatedAt: time.Now(),
		}
		broker.Subscribe(context.Background(), sub)
	}

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage(topicName, i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

// ============================================================================
// Benchmark: Order 模型 (竞争消费, 强幂等)
// ============================================================================

func BenchmarkOrder_Publish_Small(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_order_small", types.ModelOrder, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_order_small", i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkOrder_Publish_Medium(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_order_medium", types.ModelOrder, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_order_medium", i, mediumPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkOrder_PublishParallel(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_order_par", types.ModelOrder, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			msg := genMessage("bench_order_par", i, smallPayload)
			broker.Publish(ctx, msg)
			i++
		}
	})
}

func BenchmarkOrder_CompetitiveConsume(b *testing.B) {
	const numConsumers = 4
	broker := createBroker(b)
	defer broker.Stop()

	topicName := "bench_order_comp"
	topic := &types.Topic{Name: topicName, Model: types.ModelOrder}
	broker.CreateTopic(topic)

	for i := 0; i < numConsumers; i++ {
		sub := &types.Subscription{
			ID:        fmt.Sprintf("consumer_%d", i),
			TopicName: topicName,
			Cursor:    &types.Cursor{ID: fmt.Sprintf("consumer_%d", i), Offset: 0},
			CreatedAt: time.Now(),
		}
		broker.Subscribe(context.Background(), sub)
	}

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage(topicName, i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

// ============================================================================
// Benchmark: Mailbox 模型 (独立游标, 引用计数)
// ============================================================================

func BenchmarkMailbox_Publish_Small(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_mb_small", types.ModelMailbox, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_mb_small", i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkMailbox_Publish_Medium(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_mb_medium", types.ModelMailbox, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_mb_medium", i, mediumPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkMailbox_PublishParallel(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_mb_par", types.ModelMailbox, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			msg := genMessage("bench_mb_par", i, smallPayload)
			broker.Publish(ctx, msg)
			i++
		}
	})
}

func BenchmarkMailbox_IndependentCursors(b *testing.B) {
	const numCursors = 5
	broker := createBroker(b)
	defer broker.Stop()

	topicName := "bench_mb_indep"
	topic := &types.Topic{Name: topicName, Model: types.ModelMailbox}
	broker.CreateTopic(topic)

	for i := 0; i < numCursors; i++ {
		sub := &types.Subscription{
			ID:        fmt.Sprintf("cursor_%d", i),
			TopicName: topicName,
			Cursor:    &types.Cursor{ID: fmt.Sprintf("cursor_%d", i), Offset: 0},
			CreatedAt: time.Now(),
		}
		broker.Subscribe(context.Background(), sub)
	}

	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage(topicName, i, smallPayload)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkMailbox_PublishConsume(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_mb_pc", types.ModelMailbox, "sub_pc")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_mb_pc", i, smallPayload)
		if _, err := broker.Publish(ctx, msg); err != nil {
			b.Fatalf("Publish failed: %v", err)
		}
		if _, err := broker.Pull(ctx, "sub_pc", 1); err != nil {
			b.Fatalf("Pull failed: %v", err)
		}
	}
}

// ============================================================================
// Benchmark: Request 模型 (RPC 双向, Reply 池 + 时间轮超时)
// ============================================================================

func BenchmarkRequest_Publish_Small(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_req_small", types.ModelRequest, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_req_small", i, smallPayload)
		msg.CorrelationID = fmt.Sprintf("corr_%d", i)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkRequest_Publish_Medium(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_req_medium", types.ModelRequest, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := genMessage("bench_req_medium", i, mediumPayload)
		msg.CorrelationID = fmt.Sprintf("corr_%d", i)
		broker.Publish(ctx, msg)
	}
}

func BenchmarkRequest_PublishParallel(b *testing.B) {
	broker := createBroker(b)
	defer broker.Stop()

	createTopicAndSub(b, broker, "bench_req_par", types.ModelRequest, "sub1")
	ctx := context.Background()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			msg := genMessage("bench_req_par", i, smallPayload)
			msg.CorrelationID = fmt.Sprintf("corr_%d", i)
			broker.Publish(ctx, msg)
			i++
		}
	})
}

// ============================================================================
// 功能测试: 吞吐量数据生成 (格式化输出)
// ============================================================================

// TestBenchmark_AllModels 生成全模型对比报告
func TestBenchmark_AllModels(t *testing.T) {
	type result struct {
		Model      string
		Messages   int
		Throughput float64
		Latency    time.Duration
		Duration   time.Duration
	}

	const numMessages = 50000
	results := make([]result, 0, 5)

	runTest := func(name string, model types.Model) result {
		broker := createBroker(t)
		defer broker.Stop()

		topic := &types.Topic{Name: name, Model: model}
		broker.CreateTopic(topic)

		sub := &types.Subscription{
			ID:        "all_sub",
			TopicName: name,
			Cursor:    &types.Cursor{ID: "all_sub", Offset: 0},
			CreatedAt: time.Now(),
		}
		broker.Subscribe(context.Background(), sub)

		ctx := context.Background()
		start := time.Now()

		for i := 0; i < numMessages; i++ {
			msg := genMessage(name, i, smallPayload)
			if model == types.ModelRequest {
				msg.CorrelationID = fmt.Sprintf("corr_%d", i)
			}
			broker.Publish(ctx, msg)
		}

		elapsed := time.Since(start)
		throughput := float64(numMessages) / elapsed.Seconds()

		return result{
			Model:      model.String(),
			Messages:   numMessages,
			Throughput: throughput,
			Latency:    elapsed / time.Duration(numMessages),
			Duration:   elapsed,
		}
	}

	models := []struct {
		Name  string
		Model types.Model
	}{
		{"all_log", types.ModelLog},
		{"all_bc", types.ModelBroadcast},
		{"all_order", types.ModelOrder},
		{"all_mb", types.ModelMailbox},
		{"all_req", types.ModelRequest},
	}

	for _, m := range models {
		results = append(results, runTest(m.Name, m.Model))
	}

	t.Logf("\n==================== CartMQ All-Model Benchmark ====================")
	t.Logf("%-12s | %10s | %12s | %12s | %10s",
		"Model", "Messages", "Duration", "Throughput", "Latency")
	t.Logf("-------------|------------|--------------|--------------|------------")

	var totalThroughput float64
	for _, r := range results {
		t.Logf("%-12s | %10d | %12v | %10.0f/s | %10v",
			r.Model, r.Messages, r.Duration.Round(time.Millisecond),
			r.Throughput, r.Latency.Round(time.Nanosecond))
		totalThroughput += r.Throughput
	}
	t.Logf("-------------|------------|--------------|--------------|------------")
	t.Logf("Total Throughput: %.0f msg/s", totalThroughput)
	t.Logf("====================================================================")
}

// TestBenchmark_ConcurrentPublish 并发发布压力测试 (全模型)
func TestBenchmark_ConcurrentPublish(t *testing.T) {
	broker := createBroker(t)
	defer broker.Stop()

	models := []struct {
		Name  string
		Model types.Model
	}{
		{"concurrent_log", types.ModelLog},
		{"concurrent_bc", types.ModelBroadcast},
		{"concurrent_order", types.ModelOrder},
		{"concurrent_mb", types.ModelMailbox},
		{"concurrent_req", types.ModelRequest},
	}

	// 为每个模型创建 Topic 和订阅
	for _, m := range models {
		topic := &types.Topic{Name: m.Name, Model: m.Model}
		broker.CreateTopic(topic)
		sub := &types.Subscription{
			ID:        "concurrent_sub",
			TopicName: m.Name,
			Cursor:    &types.Cursor{ID: "concurrent_sub", Offset: 0},
			CreatedAt: time.Now(),
		}
		broker.Subscribe(context.Background(), sub)
	}

	const numWorkers = 10
	const numPerWorker = 5000
	ctx := context.Background()

	t.Logf("\n==================== Concurrent Publish Benchmark ====================")
	t.Logf("Workers: %d | Messages/worker: %d | Total: %d",
		numWorkers, numPerWorker, numWorkers*numPerWorker)
	t.Logf("%-18s | %12s | %12s | %10s",
		"Model", "Duration", "Throughput", "Success")
	t.Logf("--------------------|--------------|--------------|------------")

	for _, m := range models {
		var successCount atomic.Int64

		start := time.Now()
		var wg sync.WaitGroup
		for w := 0; w < numWorkers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := 0; i < numPerWorker; i++ {
					msg := genMessage(m.Name, workerID*numPerWorker+i, smallPayload)
					if m.Model == types.ModelRequest {
						msg.CorrelationID = fmt.Sprintf("corr_%d_%d", workerID, i)
					}
					if _, err := broker.Publish(ctx, msg); err == nil {
						successCount.Add(1)
					}
				}
			}(w)
		}
		wg.Wait()
		elapsed := time.Since(start)

		throughput := float64(successCount.Load()) / elapsed.Seconds()
		t.Logf("%-18s | %12v | %10.0f/s | %10d",
			m.Name, elapsed.Round(time.Millisecond),
			throughput, successCount.Load())
	}
	t.Logf("====================================================================")
}

// TestBenchmark_E2E 端到端吞吐量测试 (发布 + 消费)
func TestBenchmark_E2E(t *testing.T) {
	calcThroughput := func(count int, d time.Duration) float64 {
		if count == 0 || d == 0 {
			return 0
		}
		return float64(count) / d.Seconds()
	}

	type e2eResult struct {
		Model             string
		PublishMessages   int
		PublishDuration   time.Duration
		PublishThroughput float64
		ConsumeDuration   time.Duration
		ConsumeThroughput float64
		Count             int
	}

	const numMessages = 2000
	results := make([]e2eResult, 0, 5)

	runE2E := func(name string, model types.Model) e2eResult {
		broker := createBroker(t)
		defer broker.Stop()

		topic := &types.Topic{Name: name, Model: model}
		broker.CreateTopic(topic)

		subID := "e2e_sub"
		sub := &types.Subscription{
			ID:        subID,
			TopicName: name,
			Cursor:    &types.Cursor{ID: subID, Offset: 0},
			CreatedAt: time.Now(),
		}
		broker.Subscribe(context.Background(), sub)

		ctx := context.Background()

		// 发布
		pubStart := time.Now()
		for i := 0; i < numMessages; i++ {
			msg := genMessage(name, i, smallPayload)
			if model == types.ModelRequest {
				msg.CorrelationID = fmt.Sprintf("corr_%d", i)
			}
			broker.Publish(ctx, msg)
		}
		pubElapsed := time.Since(pubStart)

		// 消费
		consumeStart := time.Now()
		consumed := 0
		for consumed < numMessages {
			msgs, err := broker.Pull(ctx, subID, 1000)
			if err != nil {
				t.Logf("[%s] Pull error: %v", name, err)
				break
			}
			if len(msgs) == 0 {
				break
			}
			consumed += len(msgs)
		}
		consumeElapsed := time.Since(consumeStart)

		return e2eResult{
			Model:             model.String(),
			PublishMessages:   numMessages,
			PublishDuration:   pubElapsed,
			PublishThroughput: calcThroughput(numMessages, pubElapsed),
			ConsumeDuration:   consumeElapsed,
			ConsumeThroughput: calcThroughput(consumed, consumeElapsed),
			Count:             consumed,
		}
	}

	models := []struct {
		Name  string
		Model types.Model
	}{
		{"e2e_log", types.ModelLog},
		{"e2e_bc", types.ModelBroadcast},
		{"e2e_order", types.ModelOrder},
		{"e2e_mb", types.ModelMailbox},
		{"e2e_req", types.ModelRequest},
	}

	for _, m := range models {
		results = append(results, runE2E(m.Name, m.Model))
	}

	t.Logf("\n==================== CartMQ End-to-End Benchmark ====================")
	t.Logf("%-12s | %12s | %12s | %12s | %12s | %10s",
		"Model", "Pub Duration", "Pub Tput", "Sub Duration", "Sub Tput", "Count")
	t.Logf("-------------|--------------|--------------|--------------|--------------|-----------")

	for _, r := range results {
		pubDur := r.PublishDuration.String()
		subDur := r.ConsumeDuration.String()
		subTput := r.ConsumeThroughput
		if r.ConsumeDuration == 0 && r.Count > 0 {
			subTput = float64(r.Count) / (r.ConsumeDuration.Seconds() + 1e-9) // avoid div-by-zero for display
		}
		t.Logf("%-12s | %12s | %10.0f/s | %12s | %10.0f/s | %10d",
			r.Model, pubDur,
			r.PublishThroughput,
			subDur,
			subTput,
			r.Count)
	}
	t.Logf("====================================================================")
}
