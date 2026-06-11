# Messaging Models

CartMQ provides five distinct messaging models, each built on one of three storage primitives. This document explains each model's semantics, use cases, and API.

## Model Comparison

| Feature | Log | Broadcast | Order | Mailbox | Request |
|---------|-----|-----------|-------|---------|---------|
| Storage Primitive | Stream | Stream | Queue | RefCountedStream | Queue |
| Delivery | Broadcast to all | Broadcast to all | Competitive | Per-cursor | Competitive |
| Idempotency | No | No | **Required** | No | **Required** |
| Acknowledgment | No-op | No-op | Explicit ACK | Reference count | Timeout + Reply |
| Cursor | Shared offset | Shared offset | Consumer-based | Independent | Consumer-based |
| DLQ | No | No | Yes | No | No |
| Delay/Timer | No | No | Via timing wheel | No | Via timing wheel |

---

## Log Model

**Primitive**: Stream  
**Pattern**: Broadcast append-only log

Every subscriber receives every message. Messages are pushed to subscriber channels. No acknowledgment — messages are fire-and-forget from the model's perspective.

### Use Cases
- IoT sensor telemetry
- Audit logging
- System event streams
- Metrics collection

### Behavior
- **Publish**: Appends to the stream, then pushes to all subscriber channels
- **Subscribe**: Registers a subscriber with a buffered channel (10,000 capacity)
- **Pull**: Drains the subscriber channel up to `batchSize`
- **Ack**: No operation (returns nil)
- **Slow consumers**: Messages are dropped silently if the channel is full

### Code Example

```go
topic := &types.Topic{Name: "sensor_events", Model: types.ModelLog}
broker.CreateTopic(topic)

// Subscribe
broker.Subscribe(ctx, &types.Subscription{ID: "sub_1", TopicName: "sensor_events"})

// Publish (10 messages)
for i := 0; i < 10; i++ {
    broker.Publish(ctx, &types.Message{
        TopicName: "sensor_events",
        Payload:   []byte(fmt.Sprintf(`{"temp": %.1f}`, 20.0+float64(i)*0.5)),
    })
}

// All subscribers receive all 10 messages
msgs, _ := broker.Pull(ctx, "sub_1", 100)
```

---

## Broadcast Model

**Primitive**: Stream  
**Pattern**: Stateless push notification

Similar to Log but designed for ephemeral notifications. No cursor tracking. Messages are delivered to all currently-connected subscribers and then discarded from the broadcast perspective.

### Use Cases
- Configuration push updates
- Feature flag toggles
- Cache invalidation signals
- Real-time notifications

### Behavior
- Identical to Log model in this implementation
- No cursor progression tracking
- Slow consumers are silently dropped

---

## Order Model

**Primitive**: Queue  
**Pattern**: Competitive consumption with strong idempotency

Multiple consumers compete for messages from a single queue. Each message is delivered to exactly one consumer. **Idempotency keys are mandatory** — publishing without one returns an error.

### Use Cases
- Order processing pipelines
- Task/job queues
- Work distribution
- Exactly-once processing workflows

### Behavior
- **Publish**: Requires `IdempotencyKey`. Checks dedup table before enqueueing. Duplicate publishes return success without re-enqueueing.
- **Subscribe**: Registers a consumer. Multiple consumers compete.
- **Pull**: Dequeues available (un-acked, unclaimed) messages up to `batchSize`
- **Ack**: Marks the message as consumed, advances consumer offset
- **DLQ**: Supports `MoveToDLQ()` for poison messages

### Idempotency Guarantee
The Order model uses the off-heap dedup table to guarantee that the same `IdempotencyKey` is processed at most once, even across broker restarts (if dedup fallback is configured).

### Code Example

```go
topic := &types.Topic{Name: "order_queue", Model: types.ModelOrder}
broker.CreateTopic(topic)

// Two competing workers
broker.Subscribe(ctx, &types.Subscription{
    ID: "worker_1", TopicName: "order_queue",
    Metadata: map[string]string{"consumer": "worker_1"},
})
broker.Subscribe(ctx, &types.Subscription{
    ID: "worker_2", TopicName: "order_queue",
    Metadata: map[string]string{"consumer": "worker_2"},
})

// Publish with idempotency key (REQUIRED)
broker.Publish(ctx, &types.Message{
    TopicName:      "order_queue",
    IdempotencyKey: "order_20240601_001", // Must be unique per message
    Payload:        []byte(`{"order_id":"001","amount":99.99}`),
})

// Each message consumed by exactly one worker
msgs, _ := broker.Pull(ctx, "worker_1", 10)
for _, msg := range msgs {
    processOrder(msg)
    broker.Ack(ctx, "worker_1", msg.ID) // Explicit ack required
}
```

---

## Mailbox Model

**Primitive**: RefCountedStream  
**Pattern**: Independent cursor with reference counting

Each subscriber maintains an independent cursor into the message stream. Subscribers progress at their own pace without blocking each other. Segments are garbage-collected when all cursors have passed them.

### Use Cases
- Multi-tenant inbox systems
- Per-user message feeds
- Independent replay/rewind consumers
- Event sourcing with multiple projections

### Behavior
- **Publish**: Appends to the refcounted stream
- **Subscribe**: Creates a new cursor. The cursor is bound to all existing segments (increments refcount).
- **Pull**: Reads from the cursor's current position up to `batchSize`
- **Ack**: Advances the cursor. When all cursors pass a segment, the segment's refcount drops to zero, making it eligible for garbage collection.
- **Cold Cursor**: Cursors inactive beyond `ColdCursorThreshold` are offloaded to cold storage

### Cursor Lifecycle

```
Subscribe → Create cursor (refcount++)
  ↓
Pull → Read from cursor position
  ↓
Ack → Advance cursor
  ↓
CollectGarbage → Free segments with refcount == 0
```

### Code Example

```go
topic := &types.Topic{Name: "user_inbox", Model: types.ModelMailbox}
broker.CreateTopic(topic)

// Two users with independent cursors
broker.Subscribe(ctx, &types.Subscription{
    ID: "user_a", TopicName: "user_inbox",
    Cursor: &types.Cursor{ID: "user_a", Offset: 0},
})
broker.Subscribe(ctx, &types.Subscription{
    ID: "user_b", TopicName: "user_inbox",
    Cursor: &types.Cursor{ID: "user_b", Offset: 0},
})

// Publish 5 messages
for i := 0; i < 5; i++ {
    broker.Publish(ctx, &types.Message{
        TopicName: "user_inbox",
        Payload:   []byte(fmt.Sprintf("msg_%d", i)),
    })
}

// user_a reads 2, user_b reads all 5 — independent progress
msgsA, _ := broker.Pull(ctx, "user_a", 2) // Gets messages 0-1
msgsB, _ := broker.Pull(ctx, "user_b", 5) // Gets messages 0-4
```

---

## Request Model

**Primitive**: Queue + ReplyPool + TimingWheel  
**Pattern**: Synchronous RPC-style request-reply

A two-way messaging model. The producer sends a request and blocks until it receives a reply (or times out). Replies are matched via `CorrelationID`. The timing wheel handles timeouts.

### Use Cases
- Microservice RPC calls over a message queue
- Synchronous command processing
- Request-response workflows
- Service orchestration

### Behavior
- **Publish**: Same as Order model (requires idempotency, uses dedup)
- **Request**: Acquires a reply pool slot with `CorrelationID`, publishes the request, blocks waiting for reply or timeout
- **Reply**: Finds the pending request by `CorrelationID` and sends the reply through the reply channel
- **Pull**: Same as Order model (competitive consumption from queue)
- **Timeout**: Timing wheel fires a timeout task that sends nil through the reply channel

### Code Example

```go
topic := &types.Topic{Name: "rpc_service", Model: types.ModelRequest}
broker.CreateTopic(topic)

// Producer: send request and wait for reply
go func() {
    reqMsg := &types.Message{
        TopicName:      "rpc_service",
        IdempotencyKey: "rpc_001",
        CorrelationID:  "corr_001",
        Payload:        []byte("ping"),
    }
    reply, err := model.Request(ctx, reqMsg, 5*time.Second)
    if err == types.ErrTimeout {
        fmt.Println("Request timed out")
    } else {
        fmt.Printf("Reply: %s\n", string(reply.Payload))
    }
}()

// Consumer: process request and send reply
msgs, _ := broker.Pull(ctx, "worker_1", 10)
for _, msg := range msgs {
    result := processRequest(msg)
    broker.Reply(ctx, msg.CorrelationID, &types.Message{
        Payload: []byte(result),
    })
}
```

## Model Selection Guide

```
Do you need exactly-once semantics?
├── Yes → Are replies required?
│   ├── Yes → Request Model
│   └── No  → Order Model
└── No → Does each consumer need independent progress?
    ├── Yes → Mailbox Model
    └── No → Is message persistence important?
        ├── Yes → Log Model
        └── No  → Broadcast Model
```