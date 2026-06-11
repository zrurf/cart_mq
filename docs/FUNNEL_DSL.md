# Funnel DSL Reference

Funnel is a SQL-like domain-specific language for managing topics, schemas, and message processing pipelines in CartMQ.

## Overview

Funnel DSL serves three purposes:

1. **DDL (Data Definition)**: Create and configure schemas and topics
2. **DML (Data Manipulation)**: Publish messages declaratively
3. **Pipeline Definition**: Define message transformation and routing pipelines

## Statements

### CREATE SCHEMA

Defines a message schema with typed fields.

```sql
CREATE SCHEMA schema_name (
    field_name TYPE,
    field_name TYPE,
    ...
);
```

**Supported types:**
- `STRING` - UTF-8 string
- `INT` - 64-bit signed integer
- `FLOAT` - 64-bit floating point
- `BOOL` - Boolean
- `BYTES` - Raw bytes
- `TIMESTAMP` - Unix timestamp

**Example:**

```sql
CREATE SCHEMA OrderSchema (
    order_id STRING,
    amount INT,
    region STRING,
    created_at TIMESTAMP
);
```

### CREATE TOPIC

Creates a messaging topic with a specified model, schema, and indexing strategy.

```sql
CREATE TOPIC topic_name
WITH MODEL = 'model_type'
SCHEMA = 'schema_name'
INDEXED BY (field1, field2, ...);
```

**Model types:** `Log`, `Broadcast`, `Order`, `Mailbox`, `Request`

**Example:**

```sql
CREATE TOPIC orders
WITH MODEL = 'Order'
SCHEMA = 'OrderSchema'
INDEXED BY (region, amount);
```

The `INDEXED BY` clause specifies which fields should be pre-computed into the index header bitmap for fast filtering. Fields are extracted and hashed at publish time, enabling O(1) header-level matching without deserialization.

### PUBLISH

Publishes a message to a topic.

```sql
PUBLISH INTO topic_name
KEY 'idempotency_key'
ROUTE TO 'route_key'
PAYLOAD '{"key": "value"}'
AFTER delay AMOUNT UNIT;
```

- `KEY`: Idempotency key (required for Order and Request models)
- `ROUTE TO`: Routing key for sharding
- `PAYLOAD`: JSON-encoded message body
- `AFTER`: Delay delivery by the specified amount and unit (`SECONDS`, `MINUTES`)

**Example:**

```sql
PUBLISH INTO orders
IDEMPOTENCY KEY 'order_20240601_001'
PAYLOAD '{"order_id":"123","amount":100,"region":"east"}'
AFTER 30 SECONDS;
```

### CREATE PIPELINE

Defines a message processing pipeline with pre-filtering and transformation steps.

```sql
CREATE PIPELINE pipeline_name ON TOPIC topic_name
BEGIN
    PRE_FILTER WHERE condition;
    TRANSFORM USING 'wasm_file.wasm';
    POST_ROUTE TO 'target_topic';
END;
```

**Pipeline steps:**
- `PRE_FILTER WHERE`: Filter messages before processing (uses the three-layer filter)
- `TRANSFORM USING`: Apply a WASM module for message transformation
- `POST_ROUTE TO`: Route transformed messages to a target topic

**Example:**

```sql
CREATE PIPELINE process_vip ON TOPIC orders
BEGIN
    PRE_FILTER WHERE region = 'east' AND amount > 50;
    TRANSFORM USING 'enrich.wasm';
    POST_ROUTE TO 'vip_orders_queue';
END;
```

## Parsing Pipeline

The Funnel DSL is processed through a classic compiler pipeline:

```
Source Text
    │
    ▼
┌─────────┐
│  Lexer  │  Tokenizes into: TokCreate, TokTopic, TokString, TokIdent, etc.
└────┬────┘
     │
     ▼
┌─────────┐
│ Parser  │  Builds AST nodes: CreateSchemaStmt, CreateTopicStmt, etc.
└────┬────┘
     │
     ▼
┌──────────┐
│ Executor │  Walks AST, calls Broker API (CreateTopic, RegisterSchema, Publish)
└──────────┘
```

## Token Reference

| Token | Example | Description |
|-------|---------|-------------|
| `TokCreate` | `CREATE` | DDL statement start |
| `TokTopic` | `TOPIC` | Topic definition |
| `TokSchema` | `SCHEMA` | Schema definition |
| `TokPublish` | `PUBLISH` | Message publication |
| `TokPipeline` | `PIPELINE` | Pipeline definition |
| `TokString` | `'hello'` | String literal |
| `TokInt` | `42` | Integer literal |
| `TokFloat` | `3.14` | Float literal |
| `TokIdent` | `order_id` | Identifier |
| `TokLParen` | `(` | Group start |
| `TokRParen` | `)` | Group end |
| `TokLBrace` | `{` | Block start |
| `TokRBrace` | `}` | Block end |
| `TokComma` | `,` | Separator |
| `TokSemicolon` | `;` | Statement terminator |
| `TokColon` | `:` | Key-value separator |
| `TokEquals` | `=` | Assignment |
| `TokEOF` | (end) | End of input |

## Error Handling

Funnel statement execution returns Go errors:

```go
err := broker.ExecuteFunnel(ctx, `
    CREATE TOPIC bad_topic
    WITH MODEL = 'InvalidModel';
`)
if err != nil {
    // "unknown model type: InvalidModel"
}
```

Lexer and parser errors are collected and returned as a combined error:

```go
stmt := "CREATE TOPIC x WITH MODEL = ;" // Syntax error
err := broker.ExecuteFunnel(ctx, stmt)
// Returns: "lexer errors: [unexpected token]"
```

## Limitations

- String literals only support single quotes; no double-quote strings
- Float literals support basic decimal format only (no scientific notation: `1e10`)
- No comment syntax
- No ALTER or DROP statements
- No SELECT or query statements
- Pipeline execution is stub-level (WASM transforms don't actually run)
- No expression evaluation in WHERE clauses (stored as raw strings)