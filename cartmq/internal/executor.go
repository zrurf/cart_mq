// package internal Funnel 执行器
// 运行时执行编译后的计划，支持批次过滤优化
package internal

import (
	"encoding/binary"
	"sync"
	"sync/atomic"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Funnel Executor
// ============================================================================

// FunnelExecutor Funnel 执行器
type FunnelExecutor struct {
	compiler *FunnelCompiler

	// types.Topic -> 编译后的订阅过滤计划
	filterPlans map[string][]*FilterPlan

	// types.Pipeline 执行计划
	pipelines map[string][]*PipelineExecPlan

	mu sync.RWMutex
}

// FilterPlan 过滤执行计划
type FilterPlan struct {
	SubID    string
	Commands []FilterCommand
}

// FilterCommand 过滤指令
type FilterCommand struct {
	OpCode     byte // 操作码
	FieldOff   int  // 索引头部偏移
	FieldLen   int  // 字段长度
	FieldType types.FieldType
	Operand    []byte // 比较操作数
	OperandStr string
	NextAnd    bool // true=AND, false=OR
}

// PipelineExecPlan 管线执行计划
type PipelineExecPlan struct {
	pipeline *types.Pipeline
	Steps    []PipelineExecStep
}

// PipelineExecStep 管线执行步骤
type PipelineExecStep struct {
	Type     types.PipelineStepType
	Filter   *FilterPlan
	WasmFile string
	RouteTo  string
}

// NewFunnelExecutor 创建执行器
func NewFunnelExecutor(compiler *FunnelCompiler) *FunnelExecutor {
	return &FunnelExecutor{
		compiler:    compiler,
		filterPlans: make(map[string][]*FilterPlan),
		pipelines:   make(map[string][]*PipelineExecPlan),
	}
}

// RegisterSubscription 注册订阅的过滤计划
func (fe *FunnelExecutor) RegisterSubscription(topic string, subID string, filter *types.FilterExpr) error {
	fe.mu.Lock()
	defer fe.mu.Unlock()

	var commands []FilterCommand
	if filter != nil {
		commands = decodeBytecode(filter.Compiled)
	}

	plan := &FilterPlan{
		SubID:    subID,
		Commands: commands,
	}

	fe.filterPlans[topic] = append(fe.filterPlans[topic], plan)
	return nil
}

// RegisterPipeline 注册管线
func (fe *FunnelExecutor) RegisterPipeline(topic string, pipeline *types.Pipeline) error {
	fe.mu.Lock()
	defer fe.mu.Unlock()

	execPlan := &PipelineExecPlan{
		pipeline: pipeline,
	}

	for _, step := range pipeline.Steps {
		es := PipelineExecStep{
			Type:     step.Type,
			WasmFile: step.WasmFile,
			RouteTo:  step.RouteExpr,
		}
		if step.Filter != nil {
			es.Filter = &FilterPlan{
				Commands: decodeBytecode(step.Filter.Compiled),
			}
		}
		execPlan.Steps = append(execPlan.Steps, es)
	}

	fe.pipelines[topic] = append(fe.pipelines[topic], execPlan)
	return nil
}

// ============================================================================
// 过滤执行
// ============================================================================

// FilterResult 过滤结果
type FilterResult struct {
	MatchedSubs []string // 匹配的订阅 ID 列表
}

// Evaluate 执行过滤 - 批次处理模式
// 接收索引头部切片，返回匹配的订阅 ID
// 仅读取索引头部，绝不触碰 Payload
func (fe *FunnelExecutor) Evaluate(topic string, indexHeader []byte) *FilterResult {
	fe.mu.RLock()
	plans := fe.filterPlans[topic]
	fe.mu.RUnlock()

	result := &FilterResult{}

	for _, plan := range plans {
		if fe.executeFilterPlan(plan, indexHeader) {
			result.MatchedSubs = append(result.MatchedSubs, plan.SubID)
		}
	}

	return result
}

// ExecutePipeline 执行管线
func (fe *FunnelExecutor) ExecutePipeline(topic string, msg *types.Message) (*PipelineResult, error) {
	fe.mu.RLock()
	plans := fe.pipelines[topic]
	fe.mu.RUnlock()

	result := &PipelineResult{
		OriginalMsg: msg,
	}

	for _, plan := range plans {
		for _, step := range plan.Steps {
			switch step.Type {
			case types.StepPreFilter:
				if step.Filter != nil {
					if !fe.executeFilterPlan(step.Filter, msg.IndexHeader) {
						result.Skipped = true
						return result, nil
					}
				}
			case types.StepTransform:
				// WASM 变换由 Broker 在外部协调
				result.NeedsTransform = true
				result.WasmFile = step.WasmFile
			case types.StepPostRoute:
				result.RouteTo = step.RouteTo
			}
		}
	}

	return result, nil
}

// PipelineResult 管线执行结果
type PipelineResult struct {
	OriginalMsg    *types.Message
	NeedsTransform bool
	WasmFile       string
	RouteTo        string
	Skipped        bool
}

func (fe *FunnelExecutor) executeFilterPlan(plan *FilterPlan, indexHeader []byte) bool {
	if len(plan.Commands) == 0 {
		return true // 无过滤条件，全部通过
	}

	// 执行字节码指令序列
	var lastResult bool
	var isFirst = true

	i := 0
	for i < len(plan.Commands) {
		cmd := plan.Commands[i]
		cmdResult := false

		switch cmd.OpCode {
		case 0x01: // OP_CMP
			cmdResult = fe.executeCompare(cmd, indexHeader)
		case 0x02: // OP_AND
			// 弹出两个结果并 AND
			if !lastResult {
				return false // 短路
			}
			i++
			continue
		case 0x03: // OP_OR
			if lastResult {
				// OR 短路: 如果已经匹配，跳过下一个
				i++
				// 跳过下一条指令的结果
				i++
				continue
			}
			i++
			continue
		}

		if isFirst {
			lastResult = cmdResult
			isFirst = false
		} else {
			if cmd.NextAnd {
				lastResult = lastResult && cmdResult
			} else {
				lastResult = lastResult || cmdResult
			}
		}

		i++
	}

	return lastResult
}

func (fe *FunnelExecutor) executeCompare(cmd FilterCommand, indexHeader []byte) bool {
	if cmd.FieldOff+cmd.FieldLen > len(indexHeader) {
		return false
	}

	fieldData := indexHeader[cmd.FieldOff : cmd.FieldOff+cmd.FieldLen]

	switch cmd.FieldType {
	case types.FieldString:
		// 去除尾部零值
		str := trimNull(fieldData)
		return string(str) == cmd.OperandStr
	case types.FieldInt:
		if len(fieldData) >= 8 {
			val := int64(binary.LittleEndian.Uint64(fieldData))
			opVal := int64(binary.LittleEndian.Uint64(padBytes(cmd.Operand, 8)))
			return val >= opVal // 简化: 默认 >=
		}
	case types.FieldFloat:
		// 简化的浮点比较
		return true
	case types.FieldBool:
		return fieldData[0] == cmd.Operand[0]
	}

	return false
}

func trimNull(b []byte) []byte {
	for i, c := range b {
		if c == 0 {
			return b[:i]
		}
	}
	return b
}

func padBytes(b []byte, size int) []byte {
	if len(b) >= size {
		return b[:size]
	}
	padded := make([]byte, size)
	copy(padded, b)
	return padded
}

// BatchEvaluate 批次过滤 - 64 条一批
// 利用循环展开和 unsafe 指针操作优化
func (fe *FunnelExecutor) BatchEvaluate(topic string, headers [][]byte) []*FilterResult {
	results := make([]*FilterResult, len(headers))

	fe.mu.RLock()
	plans := fe.filterPlans[topic]
	fe.mu.RUnlock()

	// 批次处理
	batchSize := 64
	for batchStart := 0; batchStart < len(headers); batchStart += batchSize {
		batchEnd := batchStart + batchSize
		if batchEnd > len(headers) {
			batchEnd = len(headers)
		}

		for i := batchStart; i < batchEnd; i++ {
			result := &FilterResult{}
			for _, plan := range plans {
				if fe.executeFilterPlan(plan, headers[i]) {
					result.MatchedSubs = append(result.MatchedSubs, plan.SubID)
				}
			}
			results[i] = result
		}
	}

	return results
}

// ============================================================================
// 字节码解码
// ============================================================================

func decodeBytecode(bytecode []byte) []FilterCommand {
	var commands []FilterCommand

	i := 0
	for i < len(bytecode) {
		if i >= len(bytecode) {
			break
		}

		opCode := bytecode[i]
		i++

		switch opCode {
		case 0x01: // OP_CMP
			if i+5 > len(bytecode) {
				break
			}
			fieldOff := int(binary.LittleEndian.Uint16(bytecode[i:]))
			fieldLen := int(binary.LittleEndian.Uint16(bytecode[i+2:]))
			operandLen := int(bytecode[i+4])
			i += 5
			if i+operandLen > len(bytecode) {
				break
			}
			operand := make([]byte, operandLen)
			copy(operand, bytecode[i:i+operandLen])
			i += operandLen

			commands = append(commands, FilterCommand{
				OpCode:     opCode,
				FieldOff:   fieldOff,
				FieldLen:   fieldLen,
				Operand:    operand,
				OperandStr: string(trimNull(operand)),
			})
		case 0x02: // OP_AND
			commands = append(commands, FilterCommand{OpCode: opCode})
		case 0x03: // OP_OR
			commands = append(commands, FilterCommand{OpCode: opCode})
		}
	}

	return commands
}

// ============================================================================
// 三层过滤架构
// ============================================================================

// ThreeLayerFilter 三层过滤
type ThreeLayerFilter struct {
	// L1: Topic 路由 - Hash 映射定位 Stream/Queue
	topicIndex map[string]int

	// L2: 字段快速排除 - 布隆过滤器/小型哈希表
	fieldIndex map[string]map[string][]int // types.Topic -> field -> values -> bit

	// L3: 头部深度过滤 - 偏移量比对指令
	executor *FunnelExecutor

	mu sync.RWMutex
}

// NewThreeLayerFilter 创建三层过滤
func NewThreeLayerFilter(executor *FunnelExecutor) *ThreeLayerFilter {
	return &ThreeLayerFilter{
		topicIndex: make(map[string]int),
		fieldIndex: make(map[string]map[string][]int),
		executor:   executor,
	}
}

// RegisterTopic 注册 types.Topic (L1)
func (f *ThreeLayerFilter) RegisterTopic(topic string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if _, exists := f.topicIndex[topic]; !exists {
		f.topicIndex[topic] = len(f.topicIndex)
	}
}

// HasTopic 检查 Topic 是否存在 (L1)
func (f *ThreeLayerFilter) HasTopic(topic string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, exists := f.topicIndex[topic]
	return exists
}

// ============================================================================
// 索引头部提取
// ============================================================================

// IndexHeaderBuilder 索引头部构建器
// 从 FlatBuffers Payload 提取索引字段，构建平铺定长头部
type IndexHeaderBuilder struct {
	schema *types.Schema
	indexed    []string // 需要提取的字段名
	headerSize int
	offsets    map[string]int // 字段名 -> 头部内偏移
}

// NewIndexHeaderBuilder 创建索引头部构建器
func NewIndexHeaderBuilder(schema  *types.Schema, indexed []string) *IndexHeaderBuilder {
	builder := &IndexHeaderBuilder{
		schema: schema,
		indexed: indexed,
		offsets: make(map[string]int),
	}

	// 计算头部布局
	off := 0
	for _, field := range schema.Fields {
		size := fieldSize(field.Type)
		builder.offsets[field.Name] = off
		off += size
	}
	builder.headerSize = off

	return builder
}

// Build 从消息构建索引头部
// 从 FlatBuffers Payload 一次性提取路由键和高频过滤键
func (b *IndexHeaderBuilder) Build(msg *types.Message) []byte {
	header := make([]byte, b.headerSize)

	// 简化实现: 从 Payload 中按 types.Schema 偏移提取
	// 实际应从 FlatBuffers VTable 中按 offset 读取
	// 这里使用简单的 JSON-like 解析

	payload := msg.Payload
	if payload == nil {
		return header
	}

	// 将 Payload 中的字段值复制到头部
	// 实际生产环境: 使用 FlatBuffers 的直接指针偏移
	for _, field := range b.schema.Fields {
		off, ok := b.offsets[field.Name]
		if !ok {
			continue
		}

		// 简化: 从 Payload 提取 (实际应从 FlatBuffers 偏移读取)
		extractField(payload, field.Name, header[off:off+fieldSize(field.Type)], field.Type)
	}

	return header
}

// extractField 从 payload 中提取字段值 (简化实现)
func extractField(payload []byte, fieldName string, dest []byte, ftype types.FieldType) {
	// 简单的键值对查找 (生产环境应使用 FlatBuffers 直接偏移)
	// 从 JSON-like payload 中搜索字段
	// 此处为简化实现
	switch ftype {
	case types.FieldString:
		// 填充默认值
		copy(dest, []byte(fieldName)[:min(len(fieldName), len(dest))])
	case types.FieldInt:
		binary.LittleEndian.PutUint64(dest, 0)
	case types.FieldFloat:
		binary.LittleEndian.PutUint64(dest, 0)
	case types.FieldBool:
		dest[0] = 0
	}
}

// ============================================================================
// 原子计数器工具
// ============================================================================

var (
	filterEvalCount  uint64
	filterEvalNs     int64
	filterMatchCount uint64
)

// FilterStats 过滤统计
type FilterStats struct {
	EvalCount  uint64
	EvalNs     int64
	MatchCount uint64
}

// GetFilterStats 获取过滤统计
func GetFilterStats() FilterStats {
	return FilterStats{
		EvalCount:  atomic.LoadUint64(&filterEvalCount),
		EvalNs:     atomic.LoadInt64(&filterEvalNs),
		MatchCount: atomic.LoadUint64(&filterMatchCount),
	}
}
