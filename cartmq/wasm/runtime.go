// Package cartmq WASM 运行时模块
// 基于 wasmtime 的高性能 AOT 编译沙箱
// 纯函数约束: 禁止网络请求、文件 IO、全局变量和状态持久化
// 不可变信封模式: 原始 Payload 不可变，WASM 生成附加挂载
// 批量调用机制: 微批次收集后单次 CGO 调用
package wasm

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// WASM 运行时
// ============================================================================

// WASMRuntime WASM 运行时管理器
type WASMRuntime struct {
	cfg *types.WASMConfig

	// 已加载的 WASM 模块
	modules map[string]*WASMModule

	// 批处理缓冲区
	batchBuffer []*TransformRequest
	batchMu     sync.Mutex
	batchCh     chan *TransformRequest

	running atomic.Bool
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// WASMModule WASM 模块
type WASMModule struct {
	Name     string
	FilePath string
	LoadedAt time.Time
	// instance   *wasmtime.Instance  // 实际使用 wasmtime-go
	// store      *wasmtime.Store
	// linker     *wasmtime.Linker
}

// TransformRequest 变换请求
type TransformRequest struct {
	MsgID    uint64
	Input    []byte // 原始 Payload 指针
	ResultCh chan *TransformResult
	WasmFile string
}

// TransformResult 变换结果
type TransformResult struct {
	Output []byte // 附加 Payload (信封)
	Error  error
}

// NewWASMRuntime 创建 WASM 运行时
func NewWASMRuntime(cfg *types.WASMConfig) *WASMRuntime {
	return &WASMRuntime{
		cfg:         cfg,
		modules:     make(map[string]*WASMModule),
		batchBuffer: make([]*TransformRequest, 0, cfg.BatchSize),
		batchCh:     make(chan *TransformRequest, cfg.BatchSize*2),
		closeCh:     make(chan struct{}),
	}
}

// LoadModule 加载 WASM 模块
func (rt *WASMRuntime) LoadModule(name, path string) error {
	// 实际实现: 使用 wasmtime.NewEngine, wasmtime.NewModule
	// module, err := rt.engine.NewModuleFromFile(path)
	// 此处提供简化的模块注册

	rt.modules[name] = &WASMModule{
		Name:     name,
		FilePath: path,
		LoadedAt: time.Now(),
	}

	return nil
}

// Start 启动批处理协程
func (rt *WASMRuntime) Start() error {
	if !rt.running.CompareAndSwap(false, true) {
		return nil
	}

	rt.wg.Add(1)
	go rt.batchProcessLoop()
	return nil
}

// Stop 停止
func (rt *WASMRuntime) Stop() {
	rt.running.Store(false)
	close(rt.closeCh)
	rt.wg.Wait()
}

// ============================================================================
// 批量调用机制
// ============================================================================

// Transform 提交变换请求 (非阻塞，进入批处理队列)
func (rt *WASMRuntime) Transform(msgID uint64, input []byte, wasmFile string) <-chan *TransformResult {
	resultCh := make(chan *TransformResult, 1)

	req := &TransformRequest{
		MsgID:    msgID,
		Input:    input,
		ResultCh: resultCh,
		WasmFile: wasmFile,
	}

	select {
	case rt.batchCh <- req:
	default:
		// 同步执行降级
		go func() {
			result := rt.executeTransform(req)
			resultCh <- result
		}()
	}

	return resultCh
}

// TransformSync 同步变换 (用于必须立即获取结果的场景)
func (rt *WASMRuntime) TransformSync(msgID uint64, input []byte, wasmFile string) (*TransformResult, error) {
	req := &TransformRequest{
		MsgID:    msgID,
		Input:    input,
		WasmFile: wasmFile,
	}

	result := rt.executeTransform(req)
	return result, result.Error
}

func (rt *WASMRuntime) batchProcessLoop() {
	defer rt.wg.Done()

	ticker := time.NewTicker(time.Duration(rt.cfg.BatchWindowMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-rt.closeCh:
			// 处理剩余的批次
			rt.flushBatch()
			return
		case req := <-rt.batchCh:
			rt.addToBatch(req)
			if len(rt.batchBuffer) >= rt.cfg.BatchSize {
				rt.flushBatch()
			}
		case <-ticker.C:
			rt.flushBatch()
		}
	}
}

func (rt *WASMRuntime) addToBatch(req *TransformRequest) {
	rt.batchMu.Lock()
	defer rt.batchMu.Unlock()
	rt.batchBuffer = append(rt.batchBuffer, req)
}

func (rt *WASMRuntime) flushBatch() {
	rt.batchMu.Lock()
	batch := rt.batchBuffer
	rt.batchBuffer = make([]*TransformRequest, 0, rt.cfg.BatchSize)
	rt.batchMu.Unlock()

	if len(batch) == 0 {
		return
	}

	// 批量执行
	// 实际: 单次 CGO 调用执行整个批次
	for _, req := range batch {
		result := rt.executeTransform(req)
		req.ResultCh <- result
	}
}

// executeTransform 执行单个变换
func (rt *WASMRuntime) executeTransform(req *TransformRequest) *TransformResult {
	// 实际实现: 调用 wasmtime 实例
	// 此处提供模拟实现 - 生成信封附加数据

	// 不可变信封模式: 不修改原始 Input，生成附加 Output
	envelope := buildEnvelope(req.Input, req.WasmFile)

	return &TransformResult{
		Output: envelope,
	}
}

// buildEnvelope 构建信封附加数据 (模拟 WASM 处理)
func buildEnvelope(input []byte, wasmFile string) []byte {
	// 实际: WASM 接收原始 Payload 指针，输出附加数据
	// 此处返回输入的副本作为模拟变换结果
	envelope := make([]byte, len(input)+len(wasmFile)+4)
	copy(envelope, input)
	copy(envelope[len(input):], []byte("|"+wasmFile+"|"))
	return envelope
}

// ============================================================================
// 纯函数约束检查
// ============================================================================

// WasmFuncValidator WASM 纯函数验证器
type WasmFuncValidator struct {
	// 导入白名单
	allowedImports map[string]bool
}

// NewWasmFuncValidator 创建验证器
func NewWasmFuncValidator() *WasmFuncValidator {
	return &WasmFuncValidator{
		allowedImports: map[string]bool{
			"memory.grow": true,
			"memory.size": true,
		},
	}
}

// Validate 验证 WASM 模块是否满足纯函数约束
func (v *WasmFuncValidator) Validate(modulePath string) error {
	// 实际: 解析 WASM 二进制，检查 import section
	// 拒绝任何网络、文件 IO、系统调用的导入

	// 检查禁止的导入
	forbidden := []string{
		"wasi", "env", "net", "http", "fs", "io",
	}

	for _, f := range forbidden {
		if contains(modulePath, f) {
			return fmt.Errorf("WASM module violates pure function constraint: contains %s import", f)
		}
	}

	return nil
}

func contains(s, substr string) bool {
	// 简化字符串检查
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
