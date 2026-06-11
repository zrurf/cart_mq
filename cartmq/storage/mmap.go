// Package cartmq 存储引擎 - mmap 内存映射工具
package storage

import (
	"os"
)

// ============================================================================
// MmapFile - 内存映射文件 (跨平台抽象)
// ============================================================================

// MmapFile 内存映射文件
type MmapFile struct {
	data   []byte
	file   *os.File
	length int64
}

// Data 返回映射的字节切片 (零拷贝)
func (m *MmapFile) Data() []byte {
	return m.data
}

// Slice 返回子切片
func (m *MmapFile) Slice(off, length int64) []byte {
	if off < 0 || off+length > m.length {
		return nil
	}
	return m.data[off : off+length]
}

// Len 返回映射长度
func (m *MmapFile) Len() int64 {
	return m.length
}

// ============================================================================
// MmapWriter - mmap 写入器
// ============================================================================

// MmapWriter 写入 mmap 文件时的辅助结构
type MmapWriter struct {
	mmap *MmapFile
	off  int64
}

// NewMmapWriter 创建 mmap 写入器
func NewMmapWriter(mmap *MmapFile, startOff int64) *MmapWriter {
	return &MmapWriter{mmap: mmap, off: startOff}
}

// Write 写入数据
func (w *MmapWriter) Write(data []byte) (int, error) {
	n := copy(w.mmap.data[w.off:], data)
	w.off += int64(n)
	return n, nil
}

// WriteByte 写入单字节
func (w *MmapWriter) WriteByte(b byte) error {
	if w.off >= w.mmap.length {
		return os.ErrInvalid
	}
	w.mmap.data[w.off] = b
	w.off++
	return nil
}

// Offset 返回当前写入位置
func (w *MmapWriter) Offset() int64 {
	return w.off
}

// Remain 返回剩余可写字节数
func (w *MmapWriter) Remain() int64 {
	return w.mmap.length - w.off
}
