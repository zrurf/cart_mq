//go:build windows

package storage

import (
	"fmt"
	"os"
)

// OpenMmap 打开并映射文件 (Windows: 文件缓冲区回退)
func OpenMmap(path string, flags int, size int64) (*MmapFile, error) {
	file, err := os.OpenFile(path, flags, 0644)
	if err != nil {
		return nil, fmt.Errorf("mmap open file: %w", err)
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("mmap stat: %w", err)
	}

	fileSize := info.Size()
	if size > 0 && fileSize == 0 {
		if err := file.Truncate(size); err != nil {
			file.Close()
			return nil, fmt.Errorf("mmap truncate: %w", err)
		}
		fileSize = size
	}

	if fileSize == 0 {
		file.Close()
		return nil, fmt.Errorf("mmap: zero-length file: %s", path)
	}

	// Windows 回退: 直接读取文件内容到内存
	data := make([]byte, fileSize)
	if _, err := file.ReadAt(data, 0); err != nil {
		file.Close()
		return nil, fmt.Errorf("mmap read: %w", err)
	}

	return &MmapFile{
		data:   data,
		file:   file,
		length: fileSize,
	}, nil
}

// CreateMmap 创建新文件并映射 (Windows: 文件缓冲区回退)
func CreateMmap(path string, size int64) (*MmapFile, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return nil, fmt.Errorf("mmap create file: %w", err)
	}

	if err := file.Truncate(size); err != nil {
		file.Close()
		os.Remove(path)
		return nil, fmt.Errorf("mmap truncate: %w", err)
	}

	// 预分配内存缓冲区作为"映射内存"，同时读取文件内容
	data := make([]byte, size)
	if n, err := file.ReadAt(data, 0); err != nil && n == 0 {
		// 新文件，数据全为空，正常
	}

	return &MmapFile{
		data:   data,
		file:   file,
		length: size,
	}, nil
}

// Sync 强制同步到磁盘
func (m *MmapFile) Sync() error {
	if m.file == nil || m.data == nil {
		return nil
	}
	// Windows 文件缓冲区: 写回文件
	if _, err := m.file.WriteAt(m.data, 0); err != nil {
		return err
	}
	return m.file.Sync()
}

// SyncRange 同步指定范围到磁盘
func (m *MmapFile) SyncRange(off, length int64) error {
	if m.file == nil || m.data == nil {
		return nil
	}
	if off < 0 {
		off = 0
	}
	if off+length > int64(len(m.data)) {
		length = int64(len(m.data)) - off
	}
	if length <= 0 {
		return nil
	}
	if _, err := m.file.WriteAt(m.data[off:off+length], off); err != nil {
		return err
	}
	return m.file.Sync()
}

// Close 释放资源并关闭文件
func (m *MmapFile) Close() error {
	m.data = nil
	return m.file.Close()
}
