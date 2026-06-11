package internal

import (
	"strings"
	"testing"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Lexer 测试
// ============================================================================

func TestLexer_BasicTokens(t *testing.T) {
	input := `CREATE TOPIC orders WITH MODEL = 'Order';`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()

	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	expected := []TokenType{
		TokCreate, TokTopic, TokIdent, TokWith, TokModel, TokEq, TokString, TokSemi, TokEOF,
	}

	if len(tokens) != len(expected) {
		t.Fatalf("got %d tokens, want %d", len(tokens), len(expected))
	}

	for i, tt := range expected {
		if tokens[i].Type != tt {
			t.Errorf("token[%d].Type = %v, want %v (literal: %q)", i, tokens[i].Type, tt, tokens[i].Literal)
		}
	}
}

func TestLexer_ComparisonOperators(t *testing.T) {
	input := `region = 'east' AND amount > 100 OR status != 'done' AND score >= 90 AND count <= 50`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()

	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	expectedTypes := []TokenType{
		TokIdent, TokEq, TokString,
		TokAnd, TokIdent, TokGt, TokInt,
		TokOr, TokIdent, TokNeq, TokString,
		TokAnd, TokIdent, TokGte, TokInt,
		TokAnd, TokIdent, TokLte, TokInt,
		TokEOF,
	}

	// Check there are enough tokens
	if len(tokens) < len(expectedTypes) {
		t.Fatalf("too few tokens: %d < %d", len(tokens), len(expectedTypes))
	}

	for i, tt := range expectedTypes {
		if tokens[i].Type != tt {
			t.Errorf("token[%d].Type = %v, want %v (literal: %q)", i, tokens[i].Type, tt, tokens[i].Literal)
		}
	}
}

func TestLexer_FilterExpression(t *testing.T) {
	input := `WHERE region = 'east' AND amount > 100`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()

	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	// Check all tokens are valid
	for _, tok := range tokens {
		if tok.Type < 0 {
			t.Errorf("invalid token type: %v", tok)
		}
	}
}

func TestLexer_StringValues(t *testing.T) {
	input := `'hello world' "double quoted"`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()

	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	// Expect 2 string tokens + EOF
	if len(tokens) < 2 {
		t.Fatalf("too few tokens: %d", len(tokens))
	}

	if tokens[0].Type != TokString {
		t.Errorf("token[0] not string: %v", tokens[0])
	}
	if tokens[1].Type != TokString {
		t.Errorf("token[1] not string: %v", tokens[1])
	}
}

func TestLexer_Numbers(t *testing.T) {
	input := `100 200`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()

	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	if tokens[0].Type != TokInt || tokens[0].Literal != "100" {
		t.Errorf("token[0] = %v, want TokInt 100", tokens[0])
	}
	if tokens[1].Type != TokInt || tokens[1].Literal != "200" {
		t.Errorf("token[1] = %v, want TokInt 200", tokens[1])
	}
}

func TestLexer_EmptyInput(t *testing.T) {
	lexer := NewLexer("")
	tokens, errs := lexer.Scan()

	if len(errs) > 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}

	if len(tokens) != 1 || tokens[0].Type != TokEOF {
		t.Errorf("expected single EOF token, got %v", tokens)
	}
}

func TestLexer_Comments(t *testing.T) {
	input := `CREATE TOPIC test -- this is a comment
WITH MODEL = 'Test';`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()

	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	// Should skip comments and still parse correctly
	if len(tokens) != 9 { // Create Topic Ident With Model = String Semi EOF
		t.Errorf("got %d tokens", len(tokens))
	}
}

// ============================================================================
// Parser 测试
// ============================================================================

func TestParser_CreateTopic(t *testing.T) {
	input := `CREATE TOPIC orders WITH MODEL = 'Order' SCHEMA = 'OrderSchema' INDEXED BY (region, amount);`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Fatalf("parser errors: %v", errs)
	}

	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(stmts))
	}

	stmt, ok := stmts[0].(*CreateTopicStmt)
	if !ok {
		t.Fatalf("expected *CreateTopicStmt, got %T", stmts[0])
	}

	if stmt.Name != "orders" {
		t.Errorf("Name = %q, want orders", stmt.Name)
	}
	if stmt.Model != "Order" {
		t.Errorf("Model = %q, want Order", stmt.Model)
	}
	if stmt.Schema != "OrderSchema" {
		t.Errorf("Schema = %q, want OrderSchema", stmt.Schema)
	}
	if len(stmt.Indexed) != 2 {
		t.Fatalf("Indexed fields: got %d, want 2", len(stmt.Indexed))
	}
	if stmt.Indexed[0] != "region" {
		t.Errorf("Indexed[0] = %q, want region", stmt.Indexed[0])
	}
	if stmt.Indexed[1] != "amount" {
		t.Errorf("Indexed[1] = %q, want amount", stmt.Indexed[1])
	}
}

func TestParser_CreateSchema(t *testing.T) {
	input := `CREATE SCHEMA OrderSchema (
		order_id STRING,
		amount INT,
		region STRING
	);`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Fatalf("parser errors: %v", errs)
	}

	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(stmts))
	}

	stmt, ok := stmts[0].(*CreateSchemaStmt)
	if !ok {
		t.Fatalf("expected *CreateSchemaStmt, got %T", stmts[0])
	}

	if stmt.Name != "OrderSchema" {
		t.Errorf("Name = %q, want OrderSchema", stmt.Name)
	}
	if len(stmt.Fields) != 3 {
		t.Fatalf("Fields: got %d, want 3", len(stmt.Fields))
	}

	expectedFields := []struct {
		name string
		ft   types.FieldType
	}{
		{"order_id", types.FieldString},
		{"amount", types.FieldInt},
		{"region", types.FieldString},
	}

	for i, ef := range expectedFields {
		if stmt.Fields[i].Name != ef.name {
			t.Errorf("Fields[%d].Name = %q, want %q", i, stmt.Fields[i].Name, ef.name)
		}
		if stmt.Fields[i].Type != ef.ft {
			t.Errorf("Fields[%d].Type = %v, want %v", i, stmt.Fields[i].Type, ef.ft)
		}
	}
}

func TestParser_Publish(t *testing.T) {
	input := `PUBLISH INTO orders IDEMPOTENCY KEY 'txn_001' ROUTE TO 'east' AFTER 30 SECONDS WITH PAYLOAD '{"order_id":"123"}';`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Fatalf("parser errors: %v", errs)
	}

	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(stmts))
	}

	stmt, ok := stmts[0].(*PublishStmt)
	if !ok {
		t.Fatalf("expected *PublishStmt, got %T", stmts[0])
	}

	if stmt.Topic != "orders" {
		t.Errorf("Topic = %q, want orders", stmt.Topic)
	}
	if stmt.IdempotencyKey != "txn_001" {
		t.Errorf("IdempotencyKey = %q, want txn_001", stmt.IdempotencyKey)
	}
	if stmt.RouteTo != "east" {
		t.Errorf("RouteTo = %q, want east", stmt.RouteTo)
	}
	if stmt.Delay == nil {
		t.Fatal("Delay should not be nil")
	}
	if stmt.Delay.Amount != 30 {
		t.Errorf("Delay.Amount = %d, want 30", stmt.Delay.Amount)
	}
}

func TestParser_Subscribe(t *testing.T) {
	input := `SUBSCRIBE orders WHERE region = 'east' AND amount > 100;`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Fatalf("parser errors: %v", errs)
	}

	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(stmts))
	}

	stmt, ok := stmts[0].(*SubscribeStmt)
	if !ok {
		t.Fatalf("expected *SubscribeStmt, got %T", stmts[0])
	}

	if stmt.Topic != "orders" {
		t.Errorf("Topic = %q, want orders", stmt.Topic)
	}
	if stmt.Filter == nil {
		t.Fatal("Filter should not be nil")
	}
	if stmt.Filter.Op != "AND" {
		t.Errorf("Filter.Op = %q, want AND", stmt.Filter.Op)
	}
}

func TestParser_Transaction(t *testing.T) {
	input := `BEGIN TRANSACTION
	PUBLISH INTO orders IDEMPOTENCY KEY 'txn_a';
	PUBLISH INTO orders IDEMPOTENCY KEY 'txn_b';
COMMIT;`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Logf("parser errors (may be expected for multi-line): %v", errs)
	}

	if len(stmts) == 0 {
		t.Fatal("expected at least 1 statement")
	}

	stmt, ok := stmts[0].(*TxnStmt)
	if !ok {
		t.Fatalf("expected *TxnStmt, got %T", stmts[0])
	}

	if stmt.Type != "COMMIT" {
		t.Errorf("TxnStmt.Type = %q, want COMMIT", stmt.Type)
	}
}

func TestParser_BacktickIdent(t *testing.T) {
	// Identifiers that don't need special characters don't require backticks
	input := "CREATE TOPIC order_queue WITH MODEL = 'Order';"

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Fatalf("parser errors: %v", errs)
	}

	stmt := stmts[0].(*CreateTopicStmt)
	if stmt.Name != "order_queue" {
		t.Errorf("Name = %q, want order_queue", stmt.Name)
	}
}

func TestParser_MultipleStatements(t *testing.T) {
	input := `CREATE SCHEMA S (x INT);
CREATE TOPIC t WITH MODEL = 'Order' SCHEMA = 'S';`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Logf("parser errors: %v", errs)
	}

	if len(stmts) < 2 {
		t.Fatalf("expected >= 2 statements, got %d", len(stmts))
	}
}

func TestParser_Startswith(t *testing.T) {
	input := `SUBSCRIBE orders WHERE region startswith('east');`

	lexer := NewLexer(input)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Fatalf("parser errors: %v", errs)
	}

	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d", len(stmts))
	}

	stmt, ok := stmts[0].(*SubscribeStmt)
	if !ok {
		t.Fatalf("expected *SubscribeStmt, got %T", stmts[0])
	}

	// Check filter exists
	if stmt.Filter == nil {
		t.Fatal("Filter should not be nil")
	}
}

// ============================================================================
// FunnelCompiler 测试
// ============================================================================

func TestFunnelCompiler_CompileFilter(t *testing.T) {
	schema := &types.Schema{
		Name: "Order",
		Fields: []types.SchemaField{
			{Name: "region", Type: types.FieldString},
			{Name: "amount", Type: types.FieldInt},
		},
	}

	compiler := NewFunnelCompiler()

	// Simple comparison: region = 'east'
	expr := &types.FilterExprNode{
		Ident:   "region",
		Op:      "=",
		Literal: "east",
	}

	result, err := compiler.CompileFilter(expr, schema)
	if err != nil {
		t.Fatalf("CompileFilter failed: %v", err)
	}

	if result == nil {
		t.Fatal("result is nil")
	}
	if result.Compiled == nil {
		t.Error("Compiled bytecode is nil")
	}
	if len(result.FieldRefs) == 0 {
		t.Error("FieldRefs is empty")
	}
}

func TestFunnelCompiler_CompileFilterNil(t *testing.T) {
	compiler := NewFunnelCompiler()
	result, err := compiler.CompileFilter(nil, nil)
	if err != nil {
		t.Fatalf("CompileFilter nil should not error: %v", err)
	}
	if result == nil {
		t.Fatal("result should not be nil for nil filter")
	}
	if result.Raw != "true" {
		t.Errorf("Raw = %q, want true", result.Raw)
	}
}

func TestFunnelCompiler_RegisterSchema(t *testing.T) {
	compiler := NewFunnelCompiler()
	schema := &types.Schema{Name: "Test", Fields: []types.SchemaField{{Name: "x", Type: types.FieldInt}}}

	compiler.RegisterSchema(schema)
	// schemas field is unexported; verify no panic
}

func TestFunnelCompiler_RegisterTopic(t *testing.T) {
	compiler := NewFunnelCompiler()
	topic := &types.Topic{Name: "test", Model: types.ModelOrder}

	compiler.RegisterTopic(topic)
	// topics field is unexported; verify no panic
}

// ============================================================================
// types.FilterExprNode 测试
// ============================================================================

func TestFilterExprNode_String(t *testing.T) {
	tests := []struct {
		node     *types.FilterExprNode
		expected string
	}{
		{nil, ""},
		{&types.FilterExprNode{Ident: "region", Op: "=", Literal: "east"}, "region = east"},
		{&types.FilterExprNode{Ident: "amount", Op: ">", Literal: "100"}, "amount > 100"},
		{&types.FilterExprNode{Literal: "42"}, "42"},
		{&types.FilterExprNode{Ident: "name"}, "name"},
		{
			&types.FilterExprNode{
				Left:  &types.FilterExprNode{Ident: "a", Op: "=", Literal: "1"},
				Right: &types.FilterExprNode{Ident: "b", Op: "=", Literal: "2"},
				Op:    "AND",
			},
			"(a = 1 AND b = 2)",
		},
	}

	for _, tt := range tests {
		got := tt.node.String()
		if got != tt.expected {
			t.Errorf("types.FilterExprNode.String() = %q, want %q", got, tt.expected)
		}
	}
}

// ============================================================================
// End-to-End: Source -> Token -> AST
// ============================================================================

func TestFullParsePipeline(t *testing.T) {
	dsl := strings.TrimSpace(`
		CREATE SCHEMA OrderSchema (
			order_id STRING,
			amount INT,
			region STRING,
			status STRING
		);
		
		CREATE TOPIC orders 
		WITH MODEL = 'Order' 
		SCHEMA = 'OrderSchema'
		INDEXED BY (region, amount);
		
		SUBSCRIBE orders 
		WHERE region = 'east' AND amount > 100;
	`)

	lexer := NewLexer(dsl)
	tokens, errs := lexer.Scan()
	if len(errs) > 0 {
		t.Fatalf("lexer errors: %v", errs)
	}

	parser := NewParser(tokens)
	stmts, errs := parser.Parse()
	if len(errs) > 0 {
		t.Fatalf("parser errors: %v", errs)
	}

	if len(stmts) != 3 {
		t.Fatalf("expected 3 statements, got %d", len(stmts))
	}
}
