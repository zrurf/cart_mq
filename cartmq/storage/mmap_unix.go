//go:build !windows

package storage

import (
	"fmt"
	"os"
	"syscall"
)

// OpenMmap 打开并映射文件 (Unix)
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

	prot := syscall.PROT_READ
	if flags&os.O_RDWR != 0 || flags&os.O_WRONLY != 0 {
		prot |= syscall.PROT_WRITE
	}

	data, err := syscall.Mmap(int(file.Fd()), 0, int(fileSize), prot, syscall.MAP_SHARED)
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("mmap syscall: %w", err)
	}

	return &MmapFile{
		data:   data,
		file:   file,
		length: fileSize,
	}, nil
}

// CreateMmap 创建新文件并映射 (Unix)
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

	data, err := syscall.Mmap(int(file.Fd()), 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		file.Close()
		os.Remove(path)
		return nil, fmt.Errorf("mmap syscall: %w", err)
	}

	return &MmapFile{
		data:   data,
		file:   file,
		length: size,
	}, nil
}

// Sync 强制同步到磁盘
func (m *MmapFile) Sync() error {
	return syscall.Msync(m.data, syscall.MS_SYNC)
}

// SyncRange 同步指定范围到磁盘
func (m *MmapFile) SyncRange(off, length int64) error {
	if off < 0 {
		off = 0
	}
	if off+length > m.length {
		length = m.length - off
	}
	if length <= 0 {
		return nil
	}
	return syscall.Msync(m.data[off:off+length], syscall.MS_SYNC)
}

// Close 取消映射并关闭文件
func (m *MmapFile) Close() error {
	var lastErr error
	if err := syscall.Munmap(m.data); err != nil {
		lastErr = fmt.Errorf("munmap: %w", err)
	}
	if err := m.file.Close(); err != nil && lastErr == nil {
		lastErr = fmt.Errorf("close: %w", err)
	}
	return lastErr
}
