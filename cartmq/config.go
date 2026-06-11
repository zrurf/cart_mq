package cartmq

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/zrurf/cart_mq/types"
)

// Config CartMQ 全局配置
type Config struct {
	// 数据目录
	DataDir string `json:"data_dir"`

	// 网络
	ListenAddr        string `json:"listen_addr"`          // QUIC 监听地址
	MaxStreamsPerConn int    `json:"max_streams_per_conn"` // 每连接最大流数 (默认 100)

	// WAL 配置
	WAL types.WALConfig `json:"wal"`

	// Data Segment 配置
	DataSegment types.SegmentConfig `json:"data_segment"`

	// 去重配置
	Dedup types.DedupConfig `json:"dedup"`

	// 调度器配置
	Scheduler types.SchedulerConfig `json:"scheduler"`

	// Mailbox 配置
	Mailbox types.MailboxConfig `json:"mailbox"`

	// WASM 配置
	WASM types.WASMConfig `json:"wasm"`

	// 性能
	MaxProcs int `json:"max_procs"` // GOMAXPROCS, 0 = 使用系统默认
}

// Validate 验证配置合法性，返回第一个错误
func (c *Config) Validate() error {
	if c.ListenAddr == "" {
		return fmt.Errorf("listen_addr must not be empty")
	}
	if c.MaxStreamsPerConn <= 0 {
		return fmt.Errorf("max_streams_per_conn must be > 0, got %d", c.MaxStreamsPerConn)
	}
	if c.MaxStreamsPerConn > 10000 {
		return fmt.Errorf("max_streams_per_conn must be <= 10000, got %d", c.MaxStreamsPerConn)
	}

	// WAL 校验
	if c.WAL.SegmentSize < 1024*1024 {
		return fmt.Errorf("wal.segment_size must be >= 1MB, got %d", c.WAL.SegmentSize)
	}
	if c.WAL.SegmentSize > 1024*1024*1024 {
		return fmt.Errorf("wal.segment_size must be <= 1GB, got %d", c.WAL.SegmentSize)
	}
	if c.WAL.GroupCommitInterval <= 0 {
		return fmt.Errorf("wal.group_commit_interval must be > 0, got %v", c.WAL.GroupCommitInterval)
	}
	if c.WAL.GroupCommitBatch <= 0 {
		return fmt.Errorf("wal.group_commit_batch must be > 0, got %d", c.WAL.GroupCommitBatch)
	}
	switch c.WAL.SyncMode {
	case "batch", "group", "sync":
	default:
		return fmt.Errorf("wal.sync_mode must be 'batch', 'group', or 'sync', got %q", c.WAL.SyncMode)
	}

	// Data Segment 校验
	if c.DataSegment.SegmentSize < 4*1024*1024 {
		return fmt.Errorf("data_segment.segment_size must be >= 4MB, got %d", c.DataSegment.SegmentSize)
	}
	if c.DataSegment.HotRetention <= 0 {
		return fmt.Errorf("data_segment.hot_retention must be > 0, got %v", c.DataSegment.HotRetention)
	}
	if c.DataSegment.WarmRetention <= c.DataSegment.HotRetention {
		return fmt.Errorf("data_segment.warm_retention (%v) must be > hot_retention (%v)", c.DataSegment.WarmRetention, c.DataSegment.HotRetention)
	}
	if c.DataSegment.ColdRetention <= c.DataSegment.WarmRetention {
		return fmt.Errorf("data_segment.cold_retention (%v) must be > warm_retention (%v)", c.DataSegment.ColdRetention, c.DataSegment.WarmRetention)
	}
	if c.DataSegment.HighWatermarkBytes <= c.DataSegment.LowWatermarkBytes {
		return fmt.Errorf("data_segment.high_watermark_bytes (%d) must be > low_watermark_bytes (%d)", c.DataSegment.HighWatermarkBytes, c.DataSegment.LowWatermarkBytes)
	}

	// Dedup 校验
	if c.Dedup.ShardCount <= 0 {
		return fmt.Errorf("dedup.shard_count must be > 0, got %d", c.Dedup.ShardCount)
	}
	if c.Dedup.LoadFactor <= 0 || c.Dedup.LoadFactor > 1.0 {
		return fmt.Errorf("dedup.load_factor must be in (0, 1.0], got %f", c.Dedup.LoadFactor)
	}

	// Scheduler 校验
	if c.Scheduler.TWheelTickMs <= 0 {
		return fmt.Errorf("scheduler.twheel_tick_ms must be > 0, got %d", c.Scheduler.TWheelTickMs)
	}
	if c.Scheduler.TWheelSlotsL1 <= 0 || c.Scheduler.TWheelSlotsL2 <= 0 || c.Scheduler.TWheelSlotsL3 <= 0 {
		return fmt.Errorf("scheduler twheel slots must all be > 0")
	}
	if c.Scheduler.SnapshotInterval <= 0 {
		return fmt.Errorf("scheduler.snapshot_interval must be > 0, got %v", c.Scheduler.SnapshotInterval)
	}

	// WASM 校验
	if c.WASM.BatchSize <= 0 {
		return fmt.Errorf("wasm.batch_size must be > 0, got %d", c.WASM.BatchSize)
	}
	if c.WASM.BatchWindowMs <= 0 {
		return fmt.Errorf("wasm.batch_window_ms must be > 0, got %d", c.WASM.BatchWindowMs)
	}

	return nil
}

// DefaultConfig 返回默认配置
func DefaultConfig() *Config {
	dataDir := defaultDataDir()
	return &Config{
		DataDir:           dataDir,
		ListenAddr:        "0.0.0.0:9000",
		MaxStreamsPerConn: 100,
		WAL: types.WALConfig{
			Dir:                 filepath.Join(dataDir, "wal"),
			SegmentSize:         64 * 1024 * 1024, // 64MB
			GroupCommitInterval: 1 * time.Millisecond,
			GroupCommitBatch:    1024,
			SyncMode:            "batch",
			SmallMsgThreshold:   4096, // 4KB
		},
		DataSegment: types.SegmentConfig{
			Dir:                filepath.Join(dataDir, "segments"),
			SegmentSize:        256 * 1024 * 1024, // 256MB
			HotRetention:       1 * time.Hour,
			WarmRetention:      24 * time.Hour,
			ColdRetention:      7 * 24 * time.Hour,
			HighWatermarkBytes: 512 * 1024 * 1024, // 512MB
			LowWatermarkBytes:  256 * 1024 * 1024, // 256MB
			MaxSegmentCount:    1024,
		},
		Dedup: types.DedupConfig{
			Dir:            filepath.Join(dataDir, "dedup"),
			ShardCount:     runtime.NumCPU(),
			InitialSizeMB:  64,
			LoadFactor:     0.75,
			WindowSize:     1_000_000,
			WindowDuration: 1 * time.Hour,
			FallbackDBPath: filepath.Join(dataDir, "dedup_fallback"),
		},
		Scheduler: types.SchedulerConfig{
			TWheelTickMs:     10,
			TWheelSlotsL1:    100,
			TWheelSlotsL2:    60,
			TWheelSlotsL3:    60,
			SnapshotDir:      filepath.Join(dataDir, "snapshots"),
			SnapshotInterval: 10 * time.Second,
		},
		Mailbox: types.MailboxConfig{
			ColdCursorThreshold: 5 * time.Minute,
			CursorStorePath:     filepath.Join(dataDir, "cursors"),
		},
		WASM: types.WASMConfig{
			Dir:           filepath.Join(dataDir, "wasm"),
			BatchSize:     64,
			BatchWindowMs: 1,
			MaxMemoryMB:   512,
		},
		MaxProcs: 0,
	}
}

func defaultDataDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return "./data"
	}
	return filepath.Join(home, ".cartmq")
}
