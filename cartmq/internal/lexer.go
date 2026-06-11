// package internal Funnel DSL 引擎
// 编译链: Source -> Lexer -> AST -> 执行计划
// 核心边界: Funnel 只管去哪、要什么，不管怎么改数据
package internal

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/zrurf/cart_mq/types"
)

// ============================================================================
// Token 定义
// ============================================================================

// TokenType token 类型
type TokenType int

const (
	TokEOF TokenType = iota
	TokIdent
	TokString
	TokInt
	TokFloat
	TokTrue
	TokFalse

	// 关键字
	TokCreate
	TokTopic
	TokSchema
	TokPublish
	TokInto
	TokSubscribe
	TokWhere
	TokWith
	TokModel
	TokPayload
	TokIndexed
	TokBy
	TokBegin
	TokTransaction
	TokCommit
	TokRollback
	TokPipeline
	TokOn
	TokEnd
	TokPreFilter
	TokTransform
	TokUsing
	TokPostRoute
	TokRoute
	TokTo
	TokAfter
	TokSeconds
	TokMinutes
	TokAt
	TokIdempotency
	TokKey
	TokAnd
	TokOr
	TokNot
	TokStartswith

	// 符号
	TokEq       // =
	TokNeq      // !=
	TokGt       // >
	TokLt       // <
	TokGte      // >=
	TokLte      // <=
	TokSemi     // ;
	TokComma    // ,
	TokLParen   // (
	TokRParen   // )
	TokBacktick // `
	TokDot      // .
	TokAssign   // := (TODO)

	// JSON
	TokLBrace // {
	TokRBrace // }
	TokLBrack // [
	TokRBrack // ]
	TokColon  // :
)

// Token 词法单元
type Token struct {
	Type    TokenType
	Literal string
	Value   interface{} // 解析后的值 (int, float, etc.)
	Pos     int         // 在源码中的位置
}

func (t Token) String() string {
	return fmt.Sprintf("Token{%v, %q}", t.Type, t.Literal)
}

// ============================================================================
// Lexer 词法分析器
// ============================================================================

// Lexer 词法分析器
type Lexer struct {
	input  []byte
	pos    int
	start  int
	tokens []Token
	errors []string
}

// NewLexer 创建词法分析器
func NewLexer(input string) *Lexer {
	return &Lexer{
		input: []byte(input),
	}
}

// Scan 扫描所有 token
func (l *Lexer) Scan() ([]Token, []string) {
	for l.pos < len(l.input) {
		l.start = l.pos
		l.scanToken()
	}

	l.tokens = append(l.tokens, Token{Type: TokEOF, Literal: "EOF", Pos: l.pos})
	return l.tokens, l.errors
}

func (l *Lexer) scanToken() {
	r := l.read()

	switch {
	case r == 0:
		return

	// 空白
	case unicode.IsSpace(r):
		l.skipWhitespace()
		return

	// 注释
	case r == '-' && l.peek() == '-':
		l.skipLine()
		return

	// 符号
	case r == '=':
		l.emit(TokEq)
	case r == '>':
		if l.peek() == '=' {
			l.read()
			l.emit(TokGte)
		} else {
			l.emit(TokGt)
		}
	case r == '<':
		if l.peek() == '=' {
			l.read()
			l.emit(TokLte)
		} else {
			l.emit(TokLt)
		}
	case r == '!':
		if l.peek() == '=' {
			l.read()
			l.emit(TokNeq)
		} else {
			l.emit(TokNot)
		}
	case r == ';':
		l.emit(TokSemi)
	case r == ',':
		l.emit(TokComma)
	case r == '(':
		l.emit(TokLParen)
	case r == ')':
		l.emit(TokRParen)
	case r == '`':
		l.emit(TokBacktick)
	case r == '.':
		l.emit(TokDot)
	case r == ':':
		l.emit(TokColon)
	case r == '{':
		l.emit(TokLBrace)
	case r == '}':
		l.emit(TokRBrace)
	case r == '[':
		l.emit(TokLBrack)
	case r == ']':
		l.emit(TokRBrack)

	// 字符串
	case r == '\'' || r == '"':
		l.scanString(r)

	// 数字
	case r >= '0' && r <= '9':
		l.scanNumber()

	// 标识符 / 关键字
	default:
		if isIdentStart(r) {
			l.scanIdent()
		} else {
			l.errorf("unexpected character: %c", r)
		}
	}
}

func (l *Lexer) read() rune {
	if l.pos >= len(l.input) {
		return 0
	}
	r, size := utf8.DecodeRune(l.input[l.pos:])
	l.pos += size
	return r
}

func (l *Lexer) peek() rune {
	if l.pos >= len(l.input) {
		return 0
	}
	r, _ := utf8.DecodeRune(l.input[l.pos:])
	return r
}

func (l *Lexer) skipWhitespace() {
	for l.pos < len(l.input) {
		r, size := utf8.DecodeRune(l.input[l.pos:])
		if !unicode.IsSpace(r) {
			break
		}
		l.pos += size
	}
}

func (l *Lexer) skipLine() {
	for l.pos < len(l.input) {
		r, size := utf8.DecodeRune(l.input[l.pos:])
		l.pos += size
		if r == '\n' {
			break
		}
	}
}

func (l *Lexer) scanString(quote rune) {
	start := l.pos // 跳过开始引号
	var buf []byte
	for l.pos < len(l.input) {
		r, size := utf8.DecodeRune(l.input[l.pos:])
		if r == '\\' {
			l.pos += size
			if l.pos >= len(l.input) {
				l.errorf("unterminated escape in string")
				return
			}
			esc, sz := utf8.DecodeRune(l.input[l.pos:])
			l.pos += sz
			switch esc {
			case 'n':
				buf = append(buf, '\n')
			case 't':
				buf = append(buf, '\t')
			case 'r':
				buf = append(buf, '\r')
			case '\\':
				buf = append(buf, '\\')
			case '\'':
				buf = append(buf, '\'')
			case '"':
				buf = append(buf, '"')
			default:
				buf = append(buf, byte(esc))
			}
			continue
		}
		if r == quote {
			l.pos += size
			if buf != nil {
				l.addToken(TokString, string(buf))
			} else {
				l.addToken(TokString, string(l.input[start:l.pos-size]))
			}
			return
		}
		l.pos += size
		buf = append(buf, l.input[l.pos-size:l.pos]...)
	}
	l.errorf("unterminated string")
}

func (l *Lexer) scanNumber() {
	hasDot := false
	for l.pos < len(l.input) {
		r := l.peek()
		if r >= '0' && r <= '9' {
			l.read()
		} else if r == '.' && !hasDot {
			hasDot = true
			l.read()
		} else {
			break
		}
	}
	if hasDot {
		l.emit(TokFloat)
	} else {
		l.emit(TokInt)
	}
}

func (l *Lexer) scanIdent() {
	for l.pos < len(l.input) {
		r := l.peek()
		if isIdentPart(r) {
			l.read()
		} else {
			break
		}
	}

	literal := string(l.input[l.start:l.pos])
	upper := strings.ToUpper(literal)

	// 关键字映射
	keywords := map[string]TokenType{
		"CREATE":      TokCreate,
		"TOPIC":       TokTopic,
		"SCHEMA":      TokSchema,
		"PUBLISH":     TokPublish,
		"INTO":        TokInto,
		"SUBSCRIBE":   TokSubscribe,
		"WHERE":       TokWhere,
		"WITH":        TokWith,
		"MODEL":       TokModel,
		"PAYLOAD":     TokPayload,
		"INDEXED":     TokIndexed,
		"BY":          TokBy,
		"BEGIN":       TokBegin,
		"TRANSACTION": TokTransaction,
		"COMMIT":      TokCommit,
		"ROLLBACK":    TokRollback,
		"PIPELINE":    TokPipeline,
		"ON":          TokOn,
		"END":         TokEnd,
		"PRE_FILTER":  TokPreFilter,
		"TRANSFORM":   TokTransform,
		"USING":       TokUsing,
		"POST_ROUTE":  TokPostRoute,
		"ROUTE":       TokRoute,
		"TO":          TokTo,
		"AFTER":       TokAfter,
		"SECONDS":     TokSeconds,
		"MINUTES":     TokMinutes,
		"AT":          TokAt,
		"IDEMPOTENCY": TokIdempotency,
		"KEY":         TokKey,
		"AND":         TokAnd,
		"OR":          TokOr,
		"NOT":         TokNot,
		"STARTSWITH":  TokStartswith,
		"TRUE":        TokTrue,
		"FALSE":       TokFalse,
	}

	if tt, ok := keywords[upper]; ok {
		l.addToken(tt, literal)
	} else {
		l.addToken(TokIdent, literal)
	}
}

func (l *Lexer) emit(tt TokenType) {
	l.addToken(tt, string(l.input[l.start:l.pos]))
}

func (l *Lexer) addToken(tt TokenType, literal string) {
	l.tokens = append(l.tokens, Token{
		Type:    tt,
		Literal: literal,
		Pos:     l.start,
	})
}

func (l *Lexer) errorf(format string, args ...interface{}) {
	l.errors = append(l.errors, fmt.Sprintf("lexer error at pos %d: %s", l.start, fmt.Sprintf(format, args...)))
}

func isIdentStart(r rune) bool {
	return unicode.IsLetter(r) || r == '_'
}

func isIdentPart(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_'
}

// ============================================================================
// AST 节点定义
// ============================================================================

// Stmt 语句接口
type Stmt interface {
	StmtType() string
}

// CreateTopicStmt CREATE Topic 语句
type CreateTopicStmt struct {
	Name    string
	Model   string
	Schema  string // types.Schema 引用名
	Fields  []types.SchemaField
	Indexed []string
}

func (s *CreateTopicStmt) StmtType() string { return "CreateTopic" }

// CreateSchemaStmt CREATE types.Schema 语句
type CreateSchemaStmt struct {
	Name   string
	Fields []types.SchemaField
}

func (s *CreateSchemaStmt) StmtType() string { return "CreateSchema" }

// PublishStmt PUBLISH 语句
type PublishStmt struct {
	Topic          string
	IdempotencyKey string
	RouteTo        string
	Delay          *DelayClause
	Payload        string // JSON 字符串
}

func (s *PublishStmt) StmtType() string { return "Publish" }

// DelayClause 延时子句
type DelayClause struct {
	IsAfter bool // AFTER vs AT
	Amount  int
	Unit    string // SECONDS, MINUTES
	At      string // AT 时间戳
}

// SubscribeStmt SUBSCRIBE 语句
type SubscribeStmt struct {
	Topic  string
	Filter *types.FilterExprNode
}

func (s *SubscribeStmt) StmtType() string { return "Subscribe" }

// TxnStmt 事务语句
type TxnStmt struct {
	Type  string // BEGIN, COMMIT, ROLLBACK
	Stmts []Stmt // BEGIN 内包含的语句
}

func (s *TxnStmt) StmtType() string { return "Transaction" }

// PipelineStmt types.Pipeline 语句
type PipelineStmt struct {
	Name  string
	Topic string
	Steps []types.PipelineStep
}

func (s *PipelineStmt) StmtType() string { return "Pipeline" }

// ============================================================================
// Parser 语法分析器
// ============================================================================

// Parser Funnel DSL 解析器
type Parser struct {
	tokens []Token
	pos    int
	errors []string
}

// NewParser 创建解析器
func NewParser(tokens []Token) *Parser {
	return &Parser{
		tokens: tokens,
	}
}

// Parse 解析 token 流，返回 AST
func (p *Parser) Parse() ([]Stmt, []string) {
	var stmts []Stmt

	for !p.isAtEnd() {
		stmt := p.parseStmt()
		if stmt != nil {
			stmts = append(stmts, stmt)
		}

		// 期望分号
		if p.match(TokSemi) {
			continue
		}

		// 没有分号且不是 EOF，报错
		if !p.isAtEnd() {
			p.errorf("expected ';' after statement, got %v", p.peek())
			// 尝试跳过到下一个分号
			p.synchronize()
		}
	}

	return stmts, p.errors
}

func (p *Parser) parseStmt() Stmt {
	if p.match(TokBegin) {
		return p.parseTransaction()
	}

	switch {
	case p.check(TokCreate):
		return p.parseCreate()
	case p.check(TokPublish):
		return p.parsePublish()
	case p.check(TokSubscribe):
		return p.parseSubscribe()
	default:
		p.errorf("unexpected token: %v", p.peek())
		p.advance()
		return nil
	}
}

func (p *Parser) parseCreate() Stmt {
	p.expect(TokCreate)

	if p.match(TokTopic) {
		return p.parseCreateTopic()
	}
	if p.match(TokSchema) {
		return p.parseCreateSchema()
	}
	if p.match(TokPipeline) {
		return p.parseCreatePipeline()
	}

	p.errorf("expected types.Topic, types.Schema, or types.Pipeline after CREATE")
	return nil
}

func (p *Parser) parseCreateTopic() *CreateTopicStmt {
	stmt := &CreateTopicStmt{}

	// Topic 名
	if tok := p.expect(TokIdent); tok != nil {
		stmt.Name = stripBackticks(tok.Literal)
	}

	// WITH model = 'model_name'
	if p.match(TokWith) {
		p.expect(TokModel)
		p.expect(TokEq)
		if tok := p.expect(TokString); tok != nil {
			stmt.Model = tok.Literal
		}
	}

	// schema = 'schema_name' 或内联定义
	if p.match(TokSchema) {
		p.expect(TokEq)
		if p.check(TokString) {
			stmt.Schema = p.advance().Literal
		} else if p.match(TokLParen) {
			stmt.Fields = p.parseFieldDefs()
			p.expect(TokRParen)
		}
	}

	// INDEXED BY (field1, field2, ...)
	if p.match(TokIndexed) {
		p.expect(TokBy)
		p.expect(TokLParen)
		for !p.check(TokRParen) && !p.isAtEnd() {
			if tok := p.expect(TokIdent); tok != nil {
				stmt.Indexed = append(stmt.Indexed, stripBackticks(tok.Literal))
			}
			if !p.match(TokComma) {
				break
			}
		}
		p.expect(TokRParen)
	}

	return stmt
}

func (p *Parser) parseCreateSchema() *CreateSchemaStmt {
	stmt := &CreateSchemaStmt{}

	if tok := p.expect(TokIdent); tok != nil {
		stmt.Name = stripBackticks(tok.Literal)
	}

	p.expect(TokLParen)
	stmt.Fields = p.parseFieldDefs()
	p.expect(TokRParen)

	return stmt
}

func (p *Parser) parseFieldDefs() []types.SchemaField {
	var fields []types.SchemaField

	for !p.check(TokRParen) && !p.isAtEnd() {
		var name string
		var ftype types.FieldType

		if tok := p.expect(TokIdent); tok != nil {
			name = stripBackticks(tok.Literal)
		}

		if tok := p.advance(); tok != nil {
			switch strings.ToUpper(tok.Literal) {
			case "STRING":
				ftype = types.FieldString
			case "INT":
				ftype = types.FieldInt
			case "FLOAT":
				ftype = types.FieldFloat
			case "BOOL":
				ftype = types.FieldBool
			default:
				p.errorf("unknown field type: %s", tok.Literal)
				ftype = types.FieldString
			}
		}

		fields = append(fields, types.SchemaField{Name: name, Type: ftype})

		if !p.match(TokComma) {
			break
		}
	}

	return fields
}

func (p *Parser) parseCreatePipeline() *PipelineStmt {
	stmt := &PipelineStmt{}

	if tok := p.expect(TokIdent); tok != nil {
		stmt.Name = stripBackticks(tok.Literal)
	}

	if p.match(TokOn) {
		p.expect(TokTopic)
		if tok := p.expect(TokIdent); tok != nil {
			stmt.Topic = stripBackticks(tok.Literal)
		}
	}

	p.expect(TokBegin)

	for !p.check(TokEnd) && !p.isAtEnd() {
		var step types.PipelineStep

		switch {
		case p.match(TokPreFilter):
			step.Type = types.StepPreFilter
			p.expect(TokWhere)
			step.Filter = p.parseRawExpression()
		case p.match(TokTransform):
			step.Type = types.StepTransform
			p.expect(TokUsing)
			if tok := p.expect(TokString); tok != nil {
				step.WasmFile = tok.Literal
			}
		case p.match(TokPostRoute):
			step.Type = types.StepPostRoute
			p.expect(TokTo)
			if tok := p.expect(TokString); tok != nil {
				step.RouteExpr = tok.Literal
			}
		default:
			p.errorf("expected PRE_FILTER, TRANSFORM, or POST_ROUTE")
			p.advance()
		}

		stmt.Steps = append(stmt.Steps, step)

		if !p.match(TokSemi) {
			break
		}
	}

	p.expect(TokEnd)

	return stmt
}

func (p *Parser) parsePublish() *PublishStmt {
	stmt := &PublishStmt{}

	p.expect(TokPublish)
	p.expect(TokInto)

	if tok := p.expect(TokIdent); tok != nil {
		stmt.Topic = stripBackticks(tok.Literal)
	}

	// IDEMPOTENCY KEY 'key'
	if p.match(TokIdempotency) {
		p.expect(TokKey)
		if tok := p.expect(TokString); tok != nil {
			stmt.IdempotencyKey = tok.Literal
		}
	}

	// ROUTE TO 'route'
	if p.match(TokRoute) {
		p.expect(TokTo)
		if tok := p.expect(TokString); tok != nil {
			stmt.RouteTo = tok.Literal
		}
	}

	// AFTER n SECONDS / AT timestamp
	if p.match(TokAfter) {
		stmt.Delay = &DelayClause{IsAfter: true}
		if tok := p.expect(TokInt); tok != nil {
			fmt.Sscanf(tok.Literal, "%d", &stmt.Delay.Amount)
		}
		if tok := p.advance(); tok != nil {
			stmt.Delay.Unit = strings.ToUpper(tok.Literal)
		}
	} else if p.match(TokAt) {
		stmt.Delay = &DelayClause{IsAfter: false}
		if tok := p.expect(TokString); tok != nil {
			stmt.Delay.At = tok.Literal
		}
	}

	// WITH PAYLOAD { ... }
	if p.match(TokWith) {
		p.expect(TokPayload)
		stmt.Payload = p.parseJSON()
	}

	return stmt
}

func (p *Parser) parseSubscribe() *SubscribeStmt {
	stmt := &SubscribeStmt{}

	p.expect(TokSubscribe)

	if tok := p.expect(TokIdent); tok != nil {
		stmt.Topic = stripBackticks(tok.Literal)
	}

	// WHERE expression
	if p.match(TokWhere) {
		stmt.Filter = p.parseFilterExpr()
	}

	return stmt
}

func (p *Parser) parseTransaction() *TxnStmt {
	stmt := &TxnStmt{Type: "BEGIN"}

	p.expect(TokTransaction)

	// 收集事务内的语句直到 COMMIT 或 ROLLBACK
	for !p.isAtEnd() {
		if p.match(TokCommit) {
			stmt.Type = "COMMIT"
			break
		}
		if p.match(TokRollback) {
			stmt.Type = "ROLLBACK"
			break
		}
		if p.match(TokPublish) {
			p.pos-- // 回退
			inner := p.parsePublish()
			stmt.Stmts = append(stmt.Stmts, inner)
		} else {
			p.advance()
		}
	}

	return stmt
}

// ============================================================================
// 表达式解析
// ============================================================================

func (p *Parser) parseFilterExpr() *types.FilterExprNode {
	return p.parseOr()
}

func (p *Parser) parseOr() *types.FilterExprNode {
	node := p.parseAnd()

	for p.match(TokOr) {
		node = &types.FilterExprNode{
			Left:  node,
			Right: p.parseAnd(),
			Op:    "OR",
		}
	}

	return node
}

func (p *Parser) parseAnd() *types.FilterExprNode {
	node := p.parseComparison()

	for p.match(TokAnd) {
		node = &types.FilterExprNode{
			Left:  node,
			Right: p.parseComparison(),
			Op:    "AND",
		}
	}

	return node
}

func (p *Parser) parseComparison() *types.FilterExprNode {
	left := p.parsePrimary()

	if p.match(TokEq, TokNeq, TokGt, TokLt, TokGte, TokLte) {
		op := p.tokens[p.pos-1]
		return &types.FilterExprNode{
			Left:  left,
			Right: p.parsePrimary(),
			Op:    op.Literal,
		}
	}

	// startswith 函数调用
	if p.check(TokStartswith) {
		op := p.advance()
		p.expect(TokLParen)
		right := p.parsePrimary()
		p.expect(TokRParen)
		return &types.FilterExprNode{
			Left:  left,
			Right: right,
			Op:    op.Literal,
		}
	}

	return left
}

func (p *Parser) parsePrimary() *types.FilterExprNode {
	if p.check(TokIdent) {
		tok := p.advance()
		return &types.FilterExprNode{
			Ident: stripBackticks(tok.Literal),
		}
	}

	if p.check(TokString) || p.check(TokInt) || p.check(TokFloat) {
		tok := p.advance()
		return &types.FilterExprNode{
			Literal: tok.Literal,
		}
	}

	if p.check(TokTrue) {
		p.advance()
		return &types.FilterExprNode{Literal: "true"}
	}
	if p.check(TokFalse) {
		p.advance()
		return &types.FilterExprNode{Literal: "false"}
	}

	p.errorf("expected expression, got %v", p.peek())
	return nil
}

func (p *Parser) parseRawExpression() *types.FilterExpr {
	// 将当前 token 位置到分号之间的内容作为原始表达式
	_ = p.parseFilterExpr()

	// 返回编译后的表达式 (简化: 只保存原始文本)
	return &types.FilterExpr{
		Raw: fmt.Sprintf("<compiled from AST>"),
	}
}

// ============================================================================
// JSON 解析器 (极简)
// ============================================================================

func (p *Parser) parseJSON() string {
	if !p.check(TokLBrace) {
		if p.check(TokString) {
			return p.advance().Literal
		}
		return ""
	}

	// 简单的 JSON 对象解析
	var result strings.Builder
	braceCount := 0

	p.advance() // 吃掉 {
	result.WriteRune('{')
	braceCount++

	for braceCount > 0 && !p.isAtEnd() {
		tok := p.advance()
		result.WriteString(tok.Literal)

		if tok.Type == TokLBrace {
			braceCount++
		} else if tok.Type == TokRBrace {
			braceCount--
		}
		if tok.Type == TokComma || tok.Type == TokColon {
			result.WriteRune(' ')
		}
	}

	return result.String()
}

// ============================================================================
// Parser 辅助方法
// ============================================================================

func (p *Parser) advance() *Token {
	if p.isAtEnd() {
		return nil
	}
	tok := &p.tokens[p.pos]
	p.pos++
	return tok
}

func (p *Parser) peek() *Token {
	if p.isAtEnd() {
		return &Token{Type: TokEOF}
	}
	return &p.tokens[p.pos]
}

func (p *Parser) check(types ...TokenType) bool {
	if p.isAtEnd() {
		return false
	}
	for _, t := range types {
		if p.tokens[p.pos].Type == t {
			return true
		}
	}
	return false
}

func (p *Parser) match(types ...TokenType) bool {
	for _, t := range types {
		if p.check(t) {
			p.advance()
			return true
		}
	}
	return false
}

func (p *Parser) expect(tt TokenType) *Token {
	if p.check(tt) {
		return p.advance()
	}
	p.errorf("expected %v, got %v", tt, p.peek())
	return nil
}

func (p *Parser) isAtEnd() bool {
	return p.pos >= len(p.tokens) || p.tokens[p.pos].Type == TokEOF
}

func (p *Parser) synchronize() {
	p.advance()
	for !p.isAtEnd() {
		if p.tokens[p.pos-1].Type == TokSemi {
			return
		}
		switch p.peek().Type {
		case TokCreate, TokPublish, TokSubscribe, TokBegin:
			return
		}
		p.advance()
	}
}

func (p *Parser) errorf(format string, args ...interface{}) {
	err := fmt.Sprintf("parser error at position %d: %s", p.pos, fmt.Sprintf(format, args...))
	p.errors = append(p.errors, err)
}

func stripBackticks(s string) string {
	if len(s) >= 2 && s[0] == '`' && s[len(s)-1] == '`' {
		return s[1 : len(s)-1]
	}
	return s
}

// ============================================================================
// Funnel 编译器 (AST -> 执行计划)
// ============================================================================

// FunnelCompiler Funnel 编译器 - 将 AST 编译为纳秒级执行计划
type FunnelCompiler struct {
	schemas map[string]*types.Schema // types.Schema 名 -> types.Schema
	topics  map[string]*types.Topic  // Topic 名 -> types.Topic
}

// NewFunnelCompiler 创建编译器
func NewFunnelCompiler() *FunnelCompiler {
	return &FunnelCompiler{
		schemas: make(map[string]*types.Schema),
		topics:  make(map[string]*types.Topic),
	}
}

// CompileFilter 编译过滤表达式为字节码指令序列
// 基于定长索引头部偏移量进行字节比对，避免字段查找与反射
func (fc *FunnelCompiler) CompileFilter(expr *types.FilterExprNode, schema *types.Schema) (*types.FilterExpr, error) {
	if expr == nil {
		return &types.FilterExpr{Raw: "true"}, nil
	}

	// 构建字段引用
	fieldRefs := fc.buildFieldRefs(expr, schema)

	// 编译为字节码指令
	bytecode := fc.compileToBytecode(expr, fieldRefs)

	return &types.FilterExpr{
		Raw:       expr.String(),
		Compiled:  bytecode,
		FieldRefs: fieldRefs,
	}, nil
}

func (fc *FunnelCompiler) buildFieldRefs(expr *types.FilterExprNode, schema *types.Schema) []types.FieldRef {
	if schema == nil {
		return nil
	}

	var refs []types.FieldRef
	offset := 0

	for _, field := range schema.Fields {
		refs = append(refs, types.FieldRef{
			Name:   field.Name,
			Offset: offset,
			Len:    fieldSize(field.Type),
			Type:   field.Type,
		})
		offset += fieldSize(field.Type)
	}

	return refs
}

func fieldSize(ft types.FieldType) int {
	switch ft {
	case types.FieldString:
		return 32 // 定长字符串 (索引头部固定宽度)
	case types.FieldInt:
		return 8
	case types.FieldFloat:
		return 8
	case types.FieldBool:
		return 1
	default:
		return 8
	}
}

// compileToBytecode 编译表达式为执行计划字节码
// 字节码指令格式 (简化):
// [OpCode:1] [FieldOffset:2] [FieldLen:2] [Operand:var]
func (fc *FunnelCompiler) compileToBytecode(expr *types.FilterExprNode, refs []types.FieldRef) []byte {
	if expr == nil {
		return nil
	}

	var bytecode []byte

	// 查找字段引用
	fieldOff := 0
	fieldLen := 0
	if expr.Ident != "" {
		for _, ref := range refs {
			if ref.Name == expr.Ident {
				fieldOff = ref.Offset
				fieldLen = ref.Len
				break
			}
		}
	}

	if expr.Op != "" {
		// 递归编译左右子树
		left := fc.compileToBytecode(expr.Left, refs)
		right := fc.compileToBytecode(expr.Right, refs)

		if expr.Op == "AND" || expr.Op == "OR" {
			bytecode = append(bytecode, left...)
			bytecode = append(bytecode, right...)
			if expr.Op == "AND" {
				bytecode = append(bytecode, 0x02) // OP_AND
			} else {
				bytecode = append(bytecode, 0x03) // OP_OR
			}
			return bytecode
		}
	}

	// 比较指令
	if expr.Ident != "" && expr.Literal != "" {
		// OP_CMP FieldOffset FieldLen OperandLen Operand
		bytecode = append(bytecode, 0x01) // OP_CMP
		bytecode = append(bytecode, byte(fieldOff), byte(fieldOff>>8))
		bytecode = append(bytecode, byte(fieldLen), byte(fieldLen>>8))
		opBytes := []byte(expr.Literal)
		bytecode = append(bytecode, byte(len(opBytes)))
		bytecode = append(bytecode, opBytes...)
		return bytecode
	}

	return bytecode
}

// RegisterSchema 注册 types.Schema
func (fc *FunnelCompiler) RegisterSchema(schema *types.Schema) {
	fc.schemas[schema.Name] = schema
}

// RegisterTopic 注册 Topic
func (fc *FunnelCompiler) RegisterTopic(topic *types.Topic) {
	fc.topics[topic.Name] = topic
}

// ============================================================================
// FunnelCompiler 辅助方法
