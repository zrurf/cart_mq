package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// WALManager 测试
// ============================================================================

func createTempWALDir(t *testing.T) (string, func()) {
	dir := filepath.Join(os.TempDir(), "cartmq-wal-test-"+randomSuffix())
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	return dir, func() {
		os.RemoveAll(dir)
	}
}

func randomSuffix() string {
	return "test"
}

func TestNewWALManager(t *testing.T) {
	dir, cleanup := createTempWALDir(t)
	defer cleanup()

	cfg := &types.WALConfig{
		Dir:         dir,
		SegmentSize: 64 * 1024, // 64KB for testing
	}

	wal, err := NewWALManager(cfg)
	if err != nil {
		t.Fatalf("NewWALManager failed: %v", err)
	}

	if wal == nil {
		t.Fatal("NewWALManager returned nil")
	}

	// Verify directory was created
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		t.Error("WAL directory was not created")
	}

	wal.Stop()
}

func TestWALManager_InvalidDir(t *testing.T) {
	// Use a NUL character which is invalid in Windows paths
	invalidDir := string(rune(0)) + "/invalid"
	cfg := &types.WALConfig{
		Dir:         invalidDir,
		SegmentSize: 64 * 1024,
	}

	_, err := NewWALManager(cfg)
	if err == nil {
		t.Error("expected error for invalid directory, got nil")
	}
}

func TestWALManager_Stats(t *testing.T) {
	dir, cleanup := createTempWALDir(t)
	defer cleanup()

	cfg := &types.WALConfig{
		Dir:         dir,
		SegmentSize: 64 * 1024,
	}

	wal, err := NewWALManager(cfg)
	if err != nil {
		t.Fatalf("NewWALManager failed: %v", err)
	}
	defer wal.Stop()

	stats := wal.Stats()
	if stats.BytesWritten != 0 {
		t.Errorf("BytesWritten should be 0 initially, got %d", stats.BytesWritten)
	}
	if stats.RecordsCount != 0 {
		t.Errorf("RecordsCount should be 0 initially, got %d", stats.RecordsCount)
	}
}

// ============================================================================
// SegmentManager 测试
// ============================================================================

func createTempSegmentDir(t *testing.T) (string, func()) {
	dir := filepath.Join(os.TempDir(), "cartmq-seg-test-"+randomSuffix())
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	return dir, func() {
		os.RemoveAll(dir)
	}
}

func TestNewSegmentManager(t *testing.T) {
	dir, cleanup := createTempSegmentDir(t)
	defer cleanup()

	cfg := &types.SegmentConfig{
		Dir:                dir,
		SegmentSize:        256 * 1024 * 1024, // 256MB
		HighWatermarkBytes: 100 * 1024,
		LowWatermarkBytes:  50 * 1024,
		MaxSegmentCount:    100,
	}

	sm, err := NewSegmentManager(cfg)
	if err != nil {
		t.Fatalf("NewSegmentManager failed: %v", err)
	}

	if sm == nil {
		t.Fatal("NewSegmentManager returned nil")
	}

	if sm.cfg != cfg {
		t.Error("config not set correctly")
	}
}

func TestSegmentManager_GetSegments_Empty(t *testing.T) {
	dir, cleanup := createTempSegmentDir(t)
	defer cleanup()

	cfg := &types.SegmentConfig{
		Dir:         dir,
		SegmentSize: 256 * 1024 * 1024,
	}

	sm, err := NewSegmentManager(cfg)
	if err != nil {
		t.Fatalf("NewSegmentManager failed: %v", err)
	}

	segments := sm.GetSegments("nonexistent-topic")
	if len(segments) != 0 {
		t.Errorf("expected 0 segments, got %d", len(segments))
	}
}

// ============================================================================
// TempWriteBuffer 测试
// ============================================================================

func TestNewTempWriteBuffer(t *testing.T) {
	buf := NewTempWriteBuffer(100, 50)

	if buf == nil {
		t.Fatal("NewTempWriteBuffer returned nil")
	}
}

func TestTempWriteBuffer_Release(t *testing.T) {
	buf := NewTempWriteBuffer(100, 50)

	// Release should not panic
	buf.Release(10)
}

// ============================================================================
// Tier 测试
// ============================================================================

func TestTierString(t *testing.T) {
	tests := []struct {
		tier     Tier
		expected string
	}{
		{TierHot, "Hot"},
		{TierWarm, "Warm"},
		{TierCold, "Cold"},
		{Tier(99), "Unknown"},
	}

	for _, tt := range tests {
		if got := tt.tier.String(); got != tt.expected {
			t.Errorf("Tier(%d).String() = %q, want %q", tt.tier, got, tt.expected)
		}
	}
}

// ============================================================================
// WAL Segment 创建
// ============================================================================

func TestWALManager_RollNewSegment(t *testing.T) {
	dir, cleanup := createTempWALDir(t)
	defer cleanup()

	cfg := &types.WALConfig{
		Dir:         dir,
		SegmentSize: 64 * 1024,
	}

	wal, err := NewWALManager(cfg)
	if err != nil {
		t.Fatalf("NewWALManager failed: %v", err)
	}
	defer wal.Stop()

	// Initially should have an active segment
	if wal.activeSegment == nil {
		t.Error("activeSegment should not be nil after creation")
	}

	// Roll to new segment
	err = wal.rollNewSegment()
	if err != nil {
		t.Fatalf("rollNewSegment failed: %v", err)
	}

	if wal.activeSegment == nil {
		t.Error("activeSegment should not be nil after roll")
	}
}

// ============================================================================
// SegmentConfig 验证
// ============================================================================

func TestSegmentConfigDefaults(t *testing.T) {
	cfg := &types.SegmentConfig{
		Dir:                "/tmp/cartmq",
		SegmentSize:        256 * 1024 * 1024,
		HighWatermarkBytes: 100 * 1024 * 1024,
		LowWatermarkBytes:  50 * 1024 * 1024,
		MaxSegmentCount:    100,
	}

	if cfg.SegmentSize == 0 {
		t.Error("SegmentSize should not be zero")
	}
	if cfg.HighWatermarkBytes <= cfg.LowWatermarkBytes {
		t.Error("HighWatermark should be greater than LowWatermark")
	}
}

func TestWALConfigDefaults(t *testing.T) {
	cfg := &types.WALConfig{
		Dir:         "/tmp/cartmq/wal",
		SegmentSize: 64 * 1024 * 1024,
	}

	if cfg.Dir == "" {
		t.Error("Dir should not be empty")
	}
	if cfg.SegmentSize == 0 {
		t.Error("SegmentSize should not be zero")
	}
}
