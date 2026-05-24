# 4. Keys and partitioning strategies

## The one-sentence answer

The key determines the partition, the partition determines ordering and parallelism — **pick the key around what you want kept-in-order**, and watch out for hot keys.

## The mental model

```
key=null     →  round-robin (sticky-batched) across all partitions
key=X        →  hash(X) % numPartitions  →  a specific partition
custom       →  you compute the partition yourself
```

So the key is the unit of "things that must arrive in order, relative to each other."

## Picking a good key

Examples:

| Scenario | Key | Why |
|---|---|---|
| Per-user clickstream | `user_id` | All clicks for a user are ordered |
| Per-account ledger | `account_id` | Debits and credits must apply in order |
| IoT device telemetry | `device_id` | Per-device timelines stay sequential |
| Per-order state changes | `order_id` | Status transitions land in order |
| Logs / metrics, order not needed | none | Maximum parallelism, no ordering needed |

## The hot-key problem

If one key dominates traffic, one partition becomes a hotspot. Symptoms:

- One consumer pinned at 100% CPU, others idle.
- That partition's lag balloons, the others stay at zero.
- Throughput plateaus far below cluster capacity.

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group workers
# look at LAG column: huge on one partition, zero on others → hot key
```

### Fix 1: composite keys

Sprinkle in a salt:

```python
key = f"{user_id}:{message_id % 8}"  # 8 sub-partitions per user
```

You lose strict per-user ordering, but if you only need ordering per (user, message-bucket) it's fine.

### Fix 2: re-key downstream

Read from the source topic, re-key by something better-distributed, write to a derived topic. Downstream consumers read the derived topic.

### Fix 3: increase partitions

Helps a little. But if a single key gets 30% of traffic, no number of partitions saves you — that key still goes to one partition.

## Custom partitioning

In rare cases you want to bypass the hash. The Python client lets you supply a partition explicitly:

```python
p.produce("orders", key="cust-A", value=v, partition=2)
```

Use sparingly — now you own the mapping, including not breaking it when adding partitions.

## When NOT to use keys

- You need maximum throughput and don't care about ordering at all.
- You want even distribution and your "natural key" is skewed.
- You're producing fan-out events meant to be partitioned by a different key downstream.

A null-key topic is perfectly fine. Don't invent a key just because tutorials say to.

## Repartitioning gotcha

If you `--alter --partitions 6` on a topic that had 3, **hash(key) % 6 ≠ hash(key) % 3**. New records for an existing key may land on a different partition than past records. Ordering is broken from that point forward.

Two options:

1. Set the partition count right at creation and never change it.
2. If you must grow: do it during a quiet window, accept the gap in per-key ordering, or migrate to a new topic.

## Common pitfalls

- Using `customer_email` as the key when the email can change (now you have records for the "same" customer on different partitions).
- Treating null-key as a bug ("we should always set a key"). Often you shouldn't.
- Trusting that `partitions=N` gives you N-way parallelism — it does, only if your key distribution is even.
- Adding partitions to "scale", breaking per-key ordering, then debugging "why are status events out of order" for a week.

## What's next

Where do you store schemas? How do producers and consumers agree on the wire format?

→ [05-serialization-and-schema-registry.md](05-serialization-and-schema-registry.md)
