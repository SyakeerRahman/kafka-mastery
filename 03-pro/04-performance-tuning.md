# 4. Performance tuning

## The one-sentence answer

Kafka throughput is mostly about **batching** — producers batch records into larger requests, consumers fetch larger pages, brokers do sequential disk I/O — and almost every "Kafka is slow" report is a batching mis-configuration.

## The mental model

```
producer:                   broker:                 consumer:
  buffer records             append to log            fetch in pages
  ↓                          ↓                        ↓
  batch by partition         flush to OS cache        process in batch
  ↓                          ↓                        ↓
  compress batch             return ack               commit offset
  ↓
  send when full
  OR linger.ms elapses
```

Three numbers govern producer throughput:

| Setting | What it does | Typical |
|---|---|---|
| `batch.size` | Max bytes per partition batch | 16KB default, 64KB-1MB for high throughput |
| `linger.ms` | Wait this long for more records before sending | 0 default — bad for throughput, good for latency |
| `compression.type` | Compress each batch | `zstd` or `lz4` for high throughput |

The single most impactful tweak: set `linger.ms=20`. You trade 20ms of latency for batches that are actually batches.

## The compression matrix

| Codec | Ratio | CPU | Best for |
|---|---|---|---|
| `none` | 1.0× | 0 | Already-binary, low-CPU brokers |
| `gzip` | high | high | Cold archival |
| `snappy` | mid | low | Latency-sensitive |
| `lz4` | mid | very low | Fast network, low CPU |
| `zstd` | high | low-mid | **Default for new pipelines** |

zstd has the best modern tradeoff. Use it unless you have a reason.

## Producer: a sensible high-throughput config

```python
Producer({
    "bootstrap.servers": "...",
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "zstd",
    "linger.ms": 20,
    "batch.size": 131072,             # 128 KB
    "buffer.memory": 67108864,        # 64 MB
    "max.in.flight.requests.per.connection": 5,
})
```

Test before tuning further. The defaults work for most use cases.

## Consumer: a sensible config

```python
Consumer({
    "fetch.min.bytes": 102400,             # wait until 100 KB available
    "fetch.max.wait.ms": 500,              # but not more than 500 ms
    "max.partition.fetch.bytes": 1048576,  # 1 MB per partition per fetch
    "max.poll.records": 500,               # per-poll batch size
})
```

Increasing `max.poll.records` lets you batch downstream operations (DB inserts, API calls). The downside: longer time between commits.

## Broker side

The big numbers:

```
num.network.threads = 3..8     # accept + handle network I/O
num.io.threads = 8..16         # disk reads/writes
num.partitions = (default)     # for auto-created topics — keep low
log.flush.interval.messages    # don't override; let the OS handle it
```

Modern Kafka relies on the OS page cache. Don't force `fsync` per-record (you'd nuke throughput). Replication is what gives you durability, not synchronous fsync.

## Where throughput actually goes

Common bottlenecks, in rough order of frequency:

1. **No batching** (`linger.ms=0`, small `batch.size`) — producer sends 1-record requests, broker can't keep up.
2. **No compression** — network is the bottleneck on busy clusters.
3. **Hot partition** — one consumer pinned, others idle (see amateur lab 3).
4. **Tiny partition count** — adding partitions usually gives linear throughput up to a point.
5. **Network** — cross-AZ or cross-region traffic; check bandwidth and RTT.
6. **Slow downstream** — your consumer is making 1 DB write per record; batch them.

## Measuring

Always measure before tuning.

```bash
docker exec -it kafka kafka-producer-perf-test \
  --topic perf --num-records 1000000 --record-size 500 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all \
                   compression.type=zstd linger.ms=20 batch.size=131072
```

Output gives you records/sec, MB/sec, and latency percentiles. Run with and without your tuning to see the effect.

## Common pitfalls

- Tuning without measuring → cargo cult.
- Cranking `batch.size` to 10 MB → memory pressure with no further throughput gain.
- Setting `linger.ms=0` "for latency" while complaining about throughput. Pick one.
- Using `gzip` everywhere because it's "the default in docs" → twice the CPU of `zstd` for similar ratio.
- Ignoring consumer-side batching. Throughput is end-to-end, not just producer-to-broker.

## What's next

What you actually monitor and alert on in production.

→ [05-monitoring-and-operations.md](05-monitoring-and-operations.md)
