package test

import (
	"testing"

	"github.com/zrurf/cart_mq/internal"
	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// FunnelExecutor Tests
// ============================================================================

func TestNewFunnelExecutor(t *testing.T) {
	compiler := internal.NewFunnelCompiler()
	executor := internal.NewFunnelExecutor(compiler)

	if executor == nil {
		t.Fatal("NewFunnelExecutor returned nil")
	}
}

func TestFunnelExecutor_RegisterSubscription(t *testing.T) {
	executor := internal.NewFunnelExecutor(internal.NewFunnelCompiler())
	filter := &types.FilterExpr{Raw: "region = 'east'", Compiled: nil}

	err := executor.RegisterSubscription("orders", "sub_1", filter)
	if err != nil {
		t.Fatalf("RegisterSubscription failed: %v", err)
	}

	err = executor.RegisterSubscription("orders", "sub_2", nil)
	if err != nil {
		t.Fatalf("RegisterSubscription with nil filter failed: %v", err)
	}
}

func TestFunnelExecutor_RegisterPipeline(t *testing.T) {
	executor := internal.NewFunnelExecutor(internal.NewFunnelCompiler())
	pipeline := &types.Pipeline{
		Name:  "test_pipe",
		Topic: "orders",
		Steps: []types.PipelineStep{
			{Type: types.StepPreFilter},
			{Type: types.StepTransform, WasmFile: "transform.wasm"},
		},
	}

	err := executor.RegisterPipeline("orders", pipeline)
	if err != nil {
		t.Fatalf("RegisterPipeline failed: %v", err)
	}
}

// ============================================================================
// ThreeLayerFilter Tests
// ============================================================================

func TestNewThreeLayerFilter(t *testing.T) {
	executor := internal.NewFunnelExecutor(internal.NewFunnelCompiler())
	tf := internal.NewThreeLayerFilter(executor)

	if tf == nil {
		t.Fatal("NewThreeLayerFilter returned nil")
	}
}

// ============================================================================
// FilterPlan / FilterCommand Structure Tests
// ============================================================================

func TestFilterPlanStructure(t *testing.T) {
	plan := &internal.FilterPlan{
		SubID: "sub_1",
		Commands: []internal.FilterCommand{
			{
				OpCode:     0x01,
				FieldOff:   0,
				FieldLen:   32,
				FieldType:  types.FieldString,
				Operand:    []byte("east"),
				OperandStr: "east",
				NextAnd:    true,
			},
		},
	}

	if plan.SubID != "sub_1" {
		t.Errorf("SubID = %q, want sub_1", plan.SubID)
	}
	if len(plan.Commands) != 1 {
		t.Errorf("expected 1 command, got %d", len(plan.Commands))
	}
	if plan.Commands[0].OpCode != 0x01 {
		t.Errorf("OpCode = %d, want 0x01", plan.Commands[0].OpCode)
	}
	if plan.Commands[0].FieldType != types.FieldString {
		t.Errorf("FieldType = %v, want FieldString", plan.Commands[0].FieldType)
	}
}

// ============================================================================
// PipelineResult Tests
// ============================================================================

func TestPipelineResult(t *testing.T) {
	msg := &types.Message{TopicName: "orders", Payload: []byte("test")}

	result := &internal.PipelineResult{
		OriginalMsg:    msg,
		Skipped:        true,
		NeedsTransform: false,
		WasmFile:       "",
		RouteTo:        "east",
	}

	if result.OriginalMsg != msg {
		t.Error("OriginalMsg not preserved")
	}
	if !result.Skipped {
		t.Error("Skipped should be true")
	}
	if result.RouteTo != "east" {
		t.Errorf("RouteTo = %q, want east", result.RouteTo)
	}
}

// ============================================================================
// FilterResult Tests
// ============================================================================

func TestFilterResult(t *testing.T) {
	result := &internal.FilterResult{
		MatchedSubs: []string{"sub_1", "sub_3"},
	}

	if len(result.MatchedSubs) != 2 {
		t.Errorf("expected 2 matched subs, got %d", len(result.MatchedSubs))
	}
	if result.MatchedSubs[0] != "sub_1" {
		t.Errorf("MatchedSubs[0] = %q, want sub_1", result.MatchedSubs[0])
	}
}

// ============================================================================
// PipelineExecPlan Tests
// ============================================================================

// PipelineExecPlan fields are unexported; skip direct construction test
func TestPipelineExecPlanNil(t *testing.T) {
	plan := &internal.PipelineExecPlan{
		Steps: []internal.PipelineExecStep{
			{Type: types.StepPreFilter, Filter: nil, WasmFile: "", RouteTo: ""},
		},
	}

	if len(plan.Steps) != 1 {
		t.Errorf("expected 1 step, got %d", len(plan.Steps))
	}
}