# Configuration Guide

CartMQ uses a JSON configuration file. If no config file is specified, reasonable defaults are used with data stored in `~/.cartmq/`.

## Complete Configuration Reference

```json
{
  "data_dir": "/var/lib/cartmq",
  "listen_addr": "0.0.0.0:9000",
  "max_streams_per_conn": 100,
  "max_procs": 0,

  "wal": {
    "dir": "/var/lib/cartmq/wal",
    "segment_size": 67108864,
    "group_commit_interval": 1000000,
    "group_commit_batch": 1024,
    "sync_mode": "batch",
    "small_msg_threshold": 4096
  },

  "data_segment": {
    "dir": "/var/lib/cartmq/segments",
    "segment_size": 268435456,
    "hot_retention": 3600000000000,
    "warm_retention": 86400000000000,
    "cold_retention": 604800000000000,
    "high_watermark_bytes": 536870912,
    "low_watermark_bytes": 268435456,
    "max_segment_count": 1024
  },

  "dedup": {
    "dir": "/var/lib/cartmq/dedup",
    "shard_count": 8,
    "initial_size_mb": 64,
    "load_factor": 0.75,
    "window_size": 1000000,
    "window_duration": 3600000000000,
    "fallback_db_path": "/var/lib/cartmq/dedup_fallback"
  },

  "scheduler": {
    "twheel_tick_ms": 10,
    "twheel_slots_l1": 100,
    "twheel_slots_l2": 60,
    "twheel_slots_l3": 60,
    "snapshot_dir": "/var/lib/cartmq/snapshots",
    "snapshot_interval": 10000000000
  },

  "mailbox": {
    "cold_cursor_threshold": 300000000000,
    "cursor_store_path": "/var/lib/cartmq/cursors"
  },

  "wasm": {
    "dir": "/var/lib/cartmq/wasm",
    "batch_size": 64,
    "batch_window_ms": 1,
    "max_memory_mb": 512
  }
}
```

## Field Reference

### Top-Level

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `data_dir` | string | `~/.cartmq` | Root data directory. All sub-directories default to paths under this. |
| `listen_addr` | string | `0.0.0.0:9000` | Network address to listen on. Must not be empty. |
| `max_streams_per_conn` | int | `100` | Maximum concurrent streams per connection. Range: 1-10000. |
| `max_procs` | int | `0` | GOMAXPROCS setting. 0 means use Go runtime default (NumCPU). |

### WAL

| Field | Type | Default | Range | Description |
|-------|------|---------|-------|-------------|
| `dir` | string | `data_dir/wal` | — | WAL segment storage directory. |
| `segment_size` | int64 | `67108864` (64MB) | 1MB - 1GB | Maximum size of a single WAL segment before rotation. |
| `group_commit_interval` | duration(ns) | `1000000` (1ms) | > 0 | Interval between automatic group commits. |
| `group_commit_batch` | int | `1024` | > 0 | Maximum number of records to batch before committing. |
| `sync_mode` | string | `batch` | `batch`, `group`, `sync` | `batch`: fsync per batch; `group`: fsync per interval; `sync`: fsync per write. |
| `small_msg_threshold` | int | `4096` (4KB) | — | Messages ≤ this size are written fully to WAL. Larger messages only write metadata. |

### Data Segment

| Field | Type | Default | Range | Description |
|-------|------|---------|-------|-------------|
| `dir` | string | `data_dir/segments` | — | Segment storage directory. |
| `segment_size` | int64 | `268435456` (256MB) | ≥ 4MB | Maximum size of a data segment. |
| `hot_retention` | duration(ns) | `3600000000000` (1h) | > 0 | Duration a segment stays in hot tier. |
| `warm_retention` | duration(ns) | `86400000000000` (24h) | > hot_retention | Duration a segment stays in warm tier. |
| `cold_retention` | duration(ns) | `604800000000000` (7d) | > warm_retention | Duration a segment stays in cold tier before deletion. |
| `high_watermark_bytes` | int64 | `536870912` (512MB) | > low_watermark | Backpressure threshold. Writes may be throttled above this. |
| `low_watermark_bytes` | int64 | `268435456` (256MB) | ≥ 0 | Backpressure release threshold. |
| `max_segment_count` | int | `1024` | — | Maximum number of active segments. |

### Dedup

| Field | Type | Default | Range | Description |
|-------|------|---------|-------|-------------|
| `dir` | string | `data_dir/dedup` | — | Dedup mmap file directory. |
| `shard_count` | int | `NumCPU` | > 0 | Number of independent shards for concurrent access. |
| `initial_size_mb` | int | `64` | — | Total initial mmap size across all shards. |
| `load_factor` | float | `0.75` | (0, 1.0] | Maximum load factor before fallback to disk. |
| `window_size` | int | `1000000` | — | Sliding window size for key eviction. |
| `window_duration` | duration(ns) | `3600000000000` (1h) | — | Sliding window time range for key eviction. |
| `fallback_db_path` | string | `data_dir/dedup_fallback` | — | Disk fallback path for overflow entries. Empty means no fallback (evict instead). |

### Scheduler

| Field | Type | Default | Range | Description |
|-------|------|---------|-------|-------------|
| `twheel_tick_ms` | int | `10` | > 0 | Timing wheel tick interval in milliseconds. |
| `twheel_slots_l1` | int | `100` | > 0 | L1 wheel slot count (covers ~1s at 10ms tick). |
| `twheel_slots_l2` | int | `60` | > 0 | L2 wheel slot count (covers ~1min at 1s tick). |
| `twheel_slots_l3` | int | `60` | > 0 | L3 wheel slot count (covers ~1h at 1min tick). |
| `snapshot_dir` | string | `data_dir/snapshots` | — | Directory for cursor snapshot files. |
| `snapshot_interval` | duration(ns) | `10000000000` (10s) | > 0 | Interval between incremental snapshots. |

### Mailbox

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `cold_cursor_threshold` | duration(ns) | `300000000000` (5min) | Inactive duration before a cursor is offloaded to cold storage. |
| `cursor_store_path` | string | `data_dir/cursors` | Path for cold cursor storage. |

### WASM

| Field | Type | Default | Range | Description |
|-------|------|---------|-------|-------------|
| `dir` | string | `data_dir/wasm` | — | Directory for WASM module files. |
| `batch_size` | int | `64` | > 0 | Number of messages to batch per transform operation. |
| `batch_window_ms` | int | `1` | > 0 | Maximum wait time (ms) to accumulate a batch before processing. |
| `max_memory_mb` | int | `512` | — | Maximum memory for WASM runtime in MB. |

## Duration Format

All duration fields use **nanoseconds** as the unit. Common values:

| Duration | Nanoseconds |
|----------|-------------|
| 1 millisecond | 1,000,000 |
| 1 second | 1,000,000,000 |
| 1 minute | 60,000,000,000 |
| 1 hour | 3,600,000,000,000 |
| 1 day | 86,400,000,000,000 |
| 7 days | 604,800,000,000,000 |

## Default Configuration

Running without a config file produces this effective configuration:

- **Network**: Listen on `0.0.0.0:9000`, max 100 streams per connection
- **WAL**: 64MB segments, 1ms group commit, 4KB small message threshold
- **Segments**: 256MB data segments, 1h hot / 24h warm / 7d cold retention
- **Dedup**: `NumCPU` shards, 64MB total, 0.75 load factor
- **Timing Wheel**: 10ms tick, L1=100/L2=60/L3=60 slots
- **Snapshots**: 10s interval
- **Mailbox**: 5min cold cursor threshold
- **WASM**: 64 batch size, 1ms window

## Validation

Configuration is validated at server startup. `Config.Validate()` checks:

- Network addresses and stream limits
- WAL segment size (1MB-1GB), sync mode (`batch`/`group`/`sync`)
- Data segment tier retention timeline (hot < warm < cold)
- Backpressure watermarks (high > low)
- Dedup shard count and load factor range
- Timing wheel slot counts and tick interval
- WASM batch size and window

Invalid configurations cause the server to exit with a descriptive error before any resources are allocated.