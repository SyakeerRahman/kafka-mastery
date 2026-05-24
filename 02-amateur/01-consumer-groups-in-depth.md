# 1. Consumer groups in depth

## The one-sentence answer

A consumer group is **a set of consumers sharing the work of reading a topic — Kafka assigns each partition to exactly one consumer in the group, and reassigns on every join/leave (a "rebalance")**.

## The mental model

Topic with 6 partitions, group with 3 consumers:

```
        partition  p0  p1  p2  p3  p4  p5
                   │   │   │   │   │   │
group "workers":   c0  c0  c1  c1  c2  c2
```

Add a 4th consumer:

```
        partition  p0  p1  p2  p3  p4  p5
                   │   │   │   │   │   │
group "workers":   c0  c1  c1  c2  c2  c3   (one possible assignment)
```

Add a *7th* consumer — they sit idle. **You cannot have more consumers in a group than partitions.** Partitions are the unit of parallelism.

Two **different** groups read the same topic independently, each with their own offsets:

```
topic "orders" partitions: [p0 p1 p2]
        ▲
        │ shared, independent reads
        │
   ┌────┴─────────────────────┐
   │ group=billing            │  offsets stored per (group, partition)
   │   reads p0,p1,p2         │
   └──────────────────────────┘
   ┌──────────────────────────┐
   │ group=analytics          │  totally separate offsets
   │   reads p0,p1,p2         │
   └──────────────────────────┘
```

## Rebalances

Whenever group membership changes — a consumer joins, leaves, dies, times out — the broker triggers a rebalance:

1. Stop the world. All members pause consumption.
2. Group coordinator (a broker) recomputes partition assignment.
3. Members get their new assignments and resume.

In Kafka 2.4+ there's also **cooperative / incremental rebalancing**, which only reshuffles the partitions that need to move. With the `cooperative-sticky` assignor, an unchanged consumer keeps its partitions across a rebalance.

```python
Consumer({
    "group.id": "workers",
    "partition.assignment.strategy": "cooperative-sticky",
})
```

This single setting often reduces consumer pause time from seconds to milliseconds. Use it.

## What triggers a rebalance

- A consumer starts and joins (`subscribe()`).
- A consumer calls `unsubscribe()` or `close()`.
- A consumer dies (process killed, network drops).
- The consumer fails to send a heartbeat within `session.timeout.ms` (default 45s).
- The consumer fails to call `poll()` within `max.poll.interval.ms` (default 5 minutes).

That last one bites people: if your processing loop takes >5 minutes between polls, the broker thinks you're dead and kicks you out.

## Watching it happen

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group workers
```

You'll see something like:

```
GROUP    TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID                 HOST
workers  orders  0          1042            1042            0    rdkafka-c0-abc...           /172.20.0.4
workers  orders  1          988             1003            15   rdkafka-c0-abc...           /172.20.0.4
workers  orders  2          1015            1015            0    rdkafka-c1-def...           /172.20.0.5
```

Spin up another consumer; describe again. You'll see partitions migrate.

## Common pitfalls

- "Adding more consumers will speed this up" — only up to the partition count.
- Long processing in a single `poll()` window → broker kicks the consumer → rebalance storm.
- Using the default `range` assignor with autoscaling — every scale event reshuffles all partitions. Use `cooperative-sticky`.
- Hot keys → one partition takes all the load → one consumer takes all the load. The other consumers are idle. Cure: re-key, or shard the key.

## What's next

What happens to records you don't want to keep forever — retention, deletion, and the alternative: compaction.

→ [02-retention-and-compaction.md](02-retention-and-compaction.md)
