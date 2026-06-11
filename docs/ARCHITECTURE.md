# Architecture Overview

## High-Level Design

CartMQ follows a **storage-compute integrated** architecture. Unlike traditional message queues that separate the storage layer from the compute layer, CartMQ co-locates storage and computation, enabling zero-copy data paths from network ingress through filtering to disk persistence.

```
┌─────────────────────────────────────────────────────────┐
│                     CartMQ Broker                        │
│                                                         │
│  ┌──────────┐  ┌──────────────┐  ┌───────────────────┐ │
│  │ Network  │  │   Compute    │  │     Storage       │ │
│  │  (QUIC)  │──│   Engine     │──│     Engine        │ │
│  │          │  │              │  │                   │ │
│  │ Stream 0 │  │ Funnel Parser│  │ WAL Manager       │ │
│  │ Stream 1 │  │ 3-Layer      │  │ Segment Manager   │ │
│  │ Stream 2+│  │   Filter     │  │ Temp Buffer       │ │
│  │          │  │ WASM Runtime │  │                   │ │
│  └──────────┘  └──────────────┘  └───────────────────┘ │
│                         │                               │
│                   ┌─────▼──────┐                        │
│                   │   Models   │                        │
│                   │ (5 types)  │                        │
│                   └────────────┘                        │
└─────────────────────────────────────────────────────────┘
```

## The Three-Tier Model

### 1. Network Layer

Based on QUIC-like protocol (currently TCP-adapter in this toy implementation):

- **Stream isolation**: Control stream (0), WAL sync stream (1), data streams (2+)
- **FlatBuffers wire format**: Zero-copy frame encoding, no JSON/Protobuf deserialization overhead
- **Frame types**: Publish, Subscribe, Ack, Pull, FunnelStmt, Error
- **0-RTT**: Session ticket caching for fast reconnection (stub)

### 2. Compute Engine

#### Funnel DSL Compiler
A SQL-like language compiler with three phases:

```
Source Text → Lexer (tokens) → Parser (AST) → Executor (actions)
```

Components:
- **Lexer**: Tokenizes Funnel statements (CREATE TOPIC, CREATE SCHEMA, PUBLISH, CREATE PIPELINE)
- **Parser**: Builds an AST from token streams
- **Executor**: Walks the AST and performs broker operations

#### Three-Layer Filtering
Messages pass through an increasingly granular filter chain:

1. **Topic Routing** (O(1)): Direct map lookup by topic name
2. **Field Index** (O(log n)): IndexedBy columns pre-computed into a header bitmap
3. **Header Deep Filter** (O(1) per field): Bitmap matching without deserialization

#### Index Header Builder
For each topic with an `INDEXED BY` clause, a header builder pre-computes a compact bitmap from the message payload. This bitmap is attached to the message and used for O(1) field-level filtering without deserialization.

### 3. Storage Engine

#### Two-Phase Threshold-Separated WAL Protocol

```
Small Message (≤ 4KB):
  Client → WAL (full payload written) → fsync → ACK
  ↓ (async)
  Data Segment constructed from WAL

Large Message (> 4KB):
  Client → WAL (metadata only written) → fsync → ACK
  ↓ (async callback)
  Data Segment (full payload written asynchronously)
```

This design ensures:
- **Small messages have single-write latency**: Only one disk I/O (WAL append + fsync)
- **Large messages avoid bloating WAL**: Metadata is small, payload goes directly to segments
- **Backpressure control**: `TempWriteBuffer` with high/low watermarks prevents memory exhaustion

#### Group Commit
WAL writes are batched in memory and flushed together:

```
Write → Append to in-memory buffer → Non-blocking signal to commit loop
                                    ↓
                          Commit loop (timer or explicit):
                          1. Copy buffer (release write lock)
                          2. Write to file
                          3. fsync
                          4. Invoke callbacks (notify segment builder)
```

#### Tiered Storage
Data segments move through three temperature tiers:

| Tier | Retention | Storage | Access Pattern |
|------|-----------|---------|---------------|
| Hot | ~1 hour | Memory-mapped | Random access |
| Warm | ~24 hours | Disk (mmap) | Sequential scan |
| Cold | ~7 days | Disk (closed) | Archive only |

Segments automatically promote/demote based on access patterns and age.

#### Off-Heap Dedup Table
An mmap-based open-addressing hash table that lives entirely outside Go's heap:

- Each slot is 32 bytes: [HashHigh:8 | Timestamp:8 | Sequence:8 | PayloadHash:4 | State:1 | Reserved:3]
- Sharded by CPU count for concurrent access
- Automatic fallback to disk (simple key-value store) when load factor exceeds threshold
- Zero GC pressure — no Go pointers in the hash table

## Messaging Models Architecture

CartMQ defines three **storage primitives** and five **business models** built on them:

### Storage Primitives

| Primitive | Semantics | Key Properties |
|-----------|-----------|----------------|
| **Stream** | Append-only log | Monotonic offset, no ACK, broadcast |
| **Queue** | FIFO with ACK | Competitive consumption, explicit acknowledgment, sliding window |
| **RefCountedStream** | Stream with per-cursor tracking | Independent cursors, reference counting, segment GC |

### Business Models

| Model | Primitive | Idempotency | ACK | Use Case |
|-------|-----------|-------------|-----|----------|
| **Log** | Stream | No | No-op | IoT telemetry, audit logs |
| **Broadcast** | Stream | No | No-op | Config push, notifications |
| **Order** | Queue | **Required** | Explicit | Task queues, order processing |
| **Mailbox** | RefCountedStream | No | Reference count | Multi-tenant inbox, independent cursors |
| **Request** | Queue + ReplyPool | **Required** | Timeout + reply | RPC, request-reply |

See [Models Documentation](MODELS.md) for detailed behavior of each model.

## Timing Wheel

A hierarchical timing wheel handles delayed message delivery and RPC timeouts:

```
L1 Wheel (10ms tick, 100 slots) → 1s window
  ↓ overflow
L2 Wheel (1s tick, 60 slots) → 1min window
  ↓ overflow
L3 Wheel (1min tick, 60 slots) → 1h window
```

Tasks cascade from higher to lower resolution wheels as time advances.

## Snapshot Manager

Incremental snapshot system for cursor state persistence:

- **Epoch-based**: Every `SnapshotInterval` (default 10s), dirty cursors are flushed
- **Incremental writes**: Only changed cursors are written to snapshot files
- **Full snapshot on stop**: A complete snapshot is taken during graceful shutdown

## Message Lifecycle

```
1. Client sends frame over QUIC stream
2. Network layer decodes frame → types.Message
3. Broker.routeMessage():
   a. Topic lookup (O(1))
   b. Index header extraction
   c. Size check → WAL path selection
   d. WAL append (blocking) or WAL+Segment (async)
   e. Pipeline execution (if configured)
   f. Model.Publish() → primitive append
4. Model delivers to subscriber(s):
   a. Log/Broadcast: push to subscriber channels
   b. Order: enqueue, competitive dequeue
   c. Mailbox: append, cursor-based pull
   d. Request: enqueue, reply-pool wait
```

## Concurrency Model

- **Broker**: Accepts frames concurrently, routes each through shared primitives protected by mutexes
- **WAL**: Single writer (buffer lock), group commit goroutine
- **Queue**: Per-queue mutex for enqueue/dequeue/ack
- **Stream**: Per-stream mutex for append
- **RefCountedStream**: RWMutex (RLock for pull/read, Lock for append/ack/gc)
- **DedupTable**: Per-shard mutex for insert, lock-free reads (atomic slot operations)

## Why "Toy-Level"

This project intentionally omits many things a production message queue needs:

- **No distributed consensus**: Single-node only. No leader election, no replication, no failover.
- **No persistent subscription state**: Cursors are in-memory. Restart loses consumer progress.
- **No message retention policies**: Messages stay in memory/segments indefinitely.
- **No security**: No TLS, no authentication, no ACLs.
- **No monitoring endpoints**: Metrics are collected but not exposed.
- **Limited error recovery**: Basic WAL replay, no segment recovery from partial writes.

The goal is to explore architectural ideas, not to build a production system.