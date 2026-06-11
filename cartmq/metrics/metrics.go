// Package cartmq 可观测性 - Prometheus Metrics + OpenTelemetry Tracing
package metrics

import (
	"context"
	"sync/atomic"
)

// ============================================================================
// 核心 Metrics
// ============================================================================

// Metrics CartMQ 监控指标集合
type Metrics struct {
	// WAL
	WALGroupCommitLatencyUs int64 // cartmq_wal_group_commit_latency_us
	WALBytesPerSec          int64 // cartmq_wal_bytes_per_sec

	// Data Segment
	DataSegBackpressureActive int64   // cartmq_dataseg_backpressure_active
	DataSegPageCacheHitRate   float64 // cartmq_data_segment_page_cache_hit_rate

	// Funnel
	FunnelFilterEvalNs int64 // cartmq_funnel_filter_eval_ns

	// Dedup
	DedupOffHeapHitRate    float64 // cartmq_dedup_offheap_hit_rate
	DedupDiskFallbackCount int64   // cartmq_dedup_disk_fallback_count

	// WASM
	PipelineWasmInvokeLatencyUs int64 // cartmq_pipeline_wasm_invoke_latency_us

	// Mailbox
	MailboxColdCursorLoadCount int64 // cartmq_mailbox_cold_cursor_load_count
	MailboxSegmentRefCount     int64 // cartmq_mailbox_segment_ref_count
}

// MetricsCollector 指标采集器
type MetricsCollector struct {
	metrics Metrics
	enabled atomic.Bool
}

// NewMetricsCollector 创建指标采集器
func NewMetricsCollector() *MetricsCollector {
	mc := &MetricsCollector{}
	mc.enabled.Store(true)
	return mc
}

// RecordWALGroupCommitLatency 记录 WAL 组提交延迟 (微秒)
func (mc *MetricsCollector) RecordWALGroupCommitLatency(latencyUs int64) {
	if !mc.enabled.Load() {
		return
	}
	atomic.StoreInt64(&mc.metrics.WALGroupCommitLatencyUs, latencyUs)
}

// RecordWALBytesPerSec 记录 WAL 吞吐量
func (mc *MetricsCollector) RecordWALBytesPerSec(bytesPerSec int64) {
	if !mc.enabled.Load() {
		return
	}
	atomic.StoreInt64(&mc.metrics.WALBytesPerSec, bytesPerSec)
}

// RecordBackpressure 记录背压状态
func (mc *MetricsCollector) RecordBackpressure(active bool) {
	if !mc.enabled.Load() {
		return
	}
	if active {
		atomic.StoreInt64(&mc.metrics.DataSegBackpressureActive, 1)
	} else {
		atomic.StoreInt64(&mc.metrics.DataSegBackpressureActive, 0)
	}
}

// RecordFilterEval 记录过滤评估耗时 (纳秒)
func (mc *MetricsCollector) RecordFilterEval(ns int64) {
	if !mc.enabled.Load() {
		return
	}
	atomic.StoreInt64(&mc.metrics.FunnelFilterEvalNs, ns)
}

// RecordDedupHitRate 记录去重命中率
func (mc *MetricsCollector) RecordDedupHitRate(rate float64) {
	if !mc.enabled.Load() {
		return
	}
	mc.metrics.DedupOffHeapHitRate = rate
}

// RecordDedupFallback 记录去重降级次数 (累加)
func (mc *MetricsCollector) RecordDedupFallback() {
	if !mc.enabled.Load() {
		return
	}
	atomic.AddInt64(&mc.metrics.DedupDiskFallbackCount, 1)
}

// RecordWasmInvokeLatency 记录 WASM 调用延迟 (微秒)
func (mc *MetricsCollector) RecordWasmInvokeLatency(latencyUs int64) {
	if !mc.enabled.Load() {
		return
	}
	atomic.StoreInt64(&mc.metrics.PipelineWasmInvokeLatencyUs, latencyUs)
}

// RecordColdCursorLoad 记录冷游标加载次数 (累加)
func (mc *MetricsCollector) RecordColdCursorLoad() {
	if !mc.enabled.Load() {
		return
	}
	atomic.AddInt64(&mc.metrics.MailboxColdCursorLoadCount, 1)
}

// RecordMailboxSegmentRefCount 记录 Mailbox Segment 引用计数
func (mc *MetricsCollector) RecordMailboxSegmentRefCount(count int64) {
	if !mc.enabled.Load() {
		return
	}
	atomic.StoreInt64(&mc.metrics.MailboxSegmentRefCount, count)
}

// Snapshot 获取当前指标快照
func (mc *MetricsCollector) Snapshot() Metrics {
	return Metrics{
		WALGroupCommitLatencyUs:     atomic.LoadInt64(&mc.metrics.WALGroupCommitLatencyUs),
		WALBytesPerSec:              atomic.LoadInt64(&mc.metrics.WALBytesPerSec),
		DataSegBackpressureActive:   atomic.LoadInt64(&mc.metrics.DataSegBackpressureActive),
		DataSegPageCacheHitRate:     mc.metrics.DataSegPageCacheHitRate,
		FunnelFilterEvalNs:          atomic.LoadInt64(&mc.metrics.FunnelFilterEvalNs),
		DedupOffHeapHitRate:         mc.metrics.DedupOffHeapHitRate,
		DedupDiskFallbackCount:      atomic.LoadInt64(&mc.metrics.DedupDiskFallbackCount),
		PipelineWasmInvokeLatencyUs: atomic.LoadInt64(&mc.metrics.PipelineWasmInvokeLatencyUs),
		MailboxColdCursorLoadCount:  atomic.LoadInt64(&mc.metrics.MailboxColdCursorLoadCount),
		MailboxSegmentRefCount:      atomic.LoadInt64(&mc.metrics.MailboxSegmentRefCount),
	}
}

// ============================================================================
// Tracing (OpenTelemetry 兼容)
// ============================================================================

// TraceSpan 跟踪 Span
type TraceSpan struct {
	TraceID    string
	SpanID     string
	ParentID   string
	Name       string
	StartTime  int64
	EndTime    int64
	Attributes map[string]string
}

// Tracer 分布式追踪器
type Tracer struct {
	spans   []*TraceSpan
	enabled atomic.Bool
}

// NewTracer 创建追踪器
func NewTracer() *Tracer {
	t := &Tracer{}
	t.enabled.Store(true)
	return t
}

// StartSpan 开始一个 Span
func (t *Tracer) StartSpan(ctx context.Context, name string) (context.Context, *TraceSpan) {
	if !t.enabled.Load() {
		return ctx, nil
	}

	span := &TraceSpan{
		Name:       name,
		Attributes: make(map[string]string),
	}
	_ = span

	return ctx, nil
}

// EndSpan 结束 Span
func (t *Tracer) EndSpan(span *TraceSpan) {
	if span == nil || !t.enabled.Load() {
		return
	}
	// 实际: 导出到 OpenTelemetry Collector
}
