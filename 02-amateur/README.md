# Tier 2 — Amateur

You know how to produce and consume. Now: how Kafka actually scales and recovers — consumer groups, replication, retention vs compaction, partitioning strategy, and the wire-format question.

You'll be able to design a topic for a real use case (event stream vs state topic), debug consumer lag and rebalances, and avoid the partitioning mistakes that cost teams a re-architecture later.

## Prerequisites

- Beginner tier complete (or equivalent experience).
- Comfortable with the CLI tools and a Python producer/consumer.
- You can read a `kafka-consumer-groups --describe` output and explain LAG.

## Lessons

1. [Consumer groups in depth](01-consumer-groups-in-depth.md)
2. [Retention and compaction](02-retention-and-compaction.md)
3. [Replication and ISRs](03-replication-and-isrs.md)
4. [Keys and partitioning strategies](04-keys-and-partitioning-strategies.md)
5. [Serialization and schema registry](05-serialization-and-schema-registry.md)

## Labs

1. [Watch a rebalance happen](hands-on/lab-01-consumer-group-rebalance.md)
2. [Retention and compaction](hands-on/lab-02-retention-and-compaction.md)
3. [Create and fix a partition hot-spot](hands-on/lab-03-partition-hot-spots.md)

## Checkpoint — you're ready for Tier 3 when you can:

- [ ] Explain a rebalance, and what triggers one, without looking it up.
- [ ] Configure `cooperative-sticky` and explain why you'd use it.
- [ ] Pick `delete` vs `compact` for a given use case and justify it.
- [ ] Describe the canonical durable producer setup (RF, `min.insync.replicas`, `acks`).
- [ ] Diagnose a hot-key issue from a `--describe` output and propose two fixes.
- [ ] Choose between JSON, Avro, and Protobuf, and articulate when a Schema Registry is worth it.

→ Next tier: [03-pro/README.md](../03-pro/README.md)
