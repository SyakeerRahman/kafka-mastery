# 3. Replication and ISRs

## The one-sentence answer

Each partition has one **leader** and N−1 **followers** on different brokers; followers continuously copy from the leader, and the set caught up is the **in-sync replicas (ISR)** — only ISRs can be elected leader if the current leader fails.

## The mental model

Topic `orders`, replication factor 3, partition 0:

```
                broker-1            broker-2            broker-3
              ┌──────────┐        ┌──────────┐        ┌──────────┐
   p0  ◄───── │ LEADER   │ ◄──── follower ───────── follower
              │ writes   │
              └──────────┘

ISR = {broker-1, broker-2, broker-3}
```

If broker-2 lags or dies, it falls out of ISR:

```
ISR = {broker-1, broker-3}   (broker-2 evicted)
```

If broker-1 (leader) dies, the controller elects a new leader from the remaining ISR. The producer experiences a brief retryable error; the consumer barely notices.

## What ISR actually means

A follower is "in-sync" if it has fetched from the leader within `replica.lag.time.max.ms` (default 30s) and is fully caught up. The leader maintains this set and tells the controller about changes.

You can see it:

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic orders
```

```
Topic: orders   PartitionCount: 3   ReplicationFactor: 3
  Topic: orders   Partition: 0   Leader: 1   Replicas: 1,2,3   Isr: 1,2,3
  Topic: orders   Partition: 1   Leader: 2   Replicas: 2,3,1   Isr: 2,3,1
  Topic: orders   Partition: 2   Leader: 3   Replicas: 3,1,2   Isr: 3,1,2
```

`Replicas` is who's *supposed* to hold this partition. `Isr` is who's *currently* caught up.

## The `min.insync.replicas` knob

With `acks=all`, the producer waits for all ISRs to acknowledge. But what counts as "all"? If a follower drops out, the ISR shrinks to just the leader. Now `acks=all` means "leader acknowledged" — same as `acks=1`. Bad surprise.

`min.insync.replicas` is the floor:

```bash
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config min.insync.replicas=2
```

With `min.insync.replicas=2` and `acks=all`:

- ISR ≥ 2 → producer succeeds, write replicated to at least 2 brokers.
- ISR drops to 1 → producer gets `NotEnoughReplicas` error and fails (better than silent unsafe writes).

**The canonical durable setup:** RF=3, `min.insync.replicas=2`, producer `acks=all`. You survive one broker failure with zero data loss.

## Single-broker dev clusters

The sample-project cluster is one broker, RF=1. Replication doesn't apply. Don't worry about `min.insync.replicas` here. But when you describe a topic, you'll see:

```
Leader: 1   Replicas: 1   Isr: 1
```

Three of the same number, because there's only one broker.

## Unclean leader election

If all ISRs are dead, do you elect an out-of-sync follower (losing data) or refuse writes (downtime)?

```bash
unclean.leader.election.enable=false   # default: refuse writes, prefer correctness
```

Leave this off. Turning it on is a "we'd rather lose data than be down" tradeoff that you should make explicitly, not by accident.

## Common pitfalls

- RF=1 in production. Any broker bounce = unavailable partition. RF=3 minimum.
- `acks=all` without `min.insync.replicas` set on the topic → fake durability.
- Not monitoring ISR shrink — followers drop silently if your network is bad or a disk is slow. Alert on `UnderReplicatedPartitions`.
- Turning on `unclean.leader.election` to "fix" availability — you've quietly opted into data loss.

## What's next

Now we'll write to and consume from multiple partitions in code, and see rebalances live.

→ [04-keys-and-partitioning-strategies.md](04-keys-and-partitioning-strategies.md)
