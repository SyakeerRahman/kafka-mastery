# 2. Retention and compaction

## The one-sentence answer

Kafka has two ways to bound a topic's size: **delete by age/bytes** (the default — `cleanup.policy=delete`), or **keep only the latest value per key** (`cleanup.policy=compact`).

## The mental model — delete policy

Records age out:

```
day 0  day 1  day 2  day 3  day 4  day 5  day 6  day 7
[r0]   [r1]   [r2]   [r3]   [r4]   [r5]   [r6]   [r7]
                              ^                       ^
                       (deleted soon)              (latest)

retention.ms = 7d  →  anything older than 7d gone
```

Configure per topic:

```bash
# keep 7 days, default
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config retention.ms=604800000

# or cap by size (per partition)
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config retention.bytes=1073741824
```

If both are set, whichever limit hits first wins.

## The mental model — compact policy

For each **key**, Kafka keeps only the latest record:

```
before compaction:
  cust-A:{credits:10}   offset 0
  cust-B:{credits:5}    offset 1
  cust-A:{credits:7}    offset 2
  cust-A:{credits:7}    offset 3  ← same value, still latest

after compaction:
  cust-B:{credits:5}    offset 1
  cust-A:{credits:7}    offset 3
```

This makes the topic look like a key-value store. It's how you can "rebuild current state" from a Kafka topic — replay it from the start and at the end you have one record per key, the latest.

## When to use which

| Use case | Policy |
|---|---|
| Event stream (clicks, orders, signups) | `delete` |
| Logs / metrics | `delete` |
| Database change capture (CDC) | `compact` |
| "Current state" topic (user profiles, config) | `compact` |
| Both an audit log AND latest-value lookup | `compact,delete` (yes, both) |

```bash
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name users \
  --alter --add-config cleanup.policy=compact
```

## Tombstones — deleting a key from a compacted topic

To delete a key, produce a record with the same key and a **null value**. That's a tombstone. After compaction, both the old records *and* the tombstone disappear:

```python
p.produce("users", key="cust-A", value=None)
```

The tombstone hangs around for `delete.retention.ms` (default 24h) to give consumers a chance to see the deletion before it's compacted away.

## How compaction actually works

Compaction runs in the background, on closed log segments (the partition file fills up, rotates, and only then becomes eligible). So you'll see "duplicate keys" in the head of the log even on a compacted topic — that's normal, they'll be cleaned up later.

Tune aggressively if needed:

```bash
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name users \
  --alter --add-config min.cleanable.dirty.ratio=0.1,segment.ms=600000
```

## Common pitfalls

- Setting `cleanup.policy=compact` on a keyless topic — useless, every record is a different "key" (null).
- Expecting compaction to be instant. It isn't. The head segment is never compacted.
- Mixing event streams with compaction. If your records are "things that happened", they each matter — don't compact.
- Forgetting that compaction means you can't replay history. The intermediate values are gone.

## What's next

Replication — how Kafka stops a broker failure from being a data loss.

→ [03-replication-and-isrs.md](03-replication-and-isrs.md)
