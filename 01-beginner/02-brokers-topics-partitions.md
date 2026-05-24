# 2. Brokers, topics, partitions

## The one-sentence answer

A **broker** is a Kafka server, a **topic** is a named stream, a **partition** is one ordered log file within a topic — and partitions are how Kafka scales.

## The mental model

```
cluster
├── broker-1 ┐
├── broker-2 │  (each broker hosts some partitions)
└── broker-3 ┘

topic "orders" (3 partitions)
├── partition 0  →  hosted by broker-1
├── partition 1  →  hosted by broker-2
└── partition 2  →  hosted by broker-3
```

Inside one partition, records have a strict order and increasing offsets:

```
partition 0:  [r0][r1][r2][r3][r4]  →  appends keep going right
```

Across partitions, there is **no** global order. Partition 0 and partition 1 are independent logs.

## Where keys come in

When you produce a record, you can attach a **key**. Kafka hashes the key to pick a partition:

```
key="cust-A"  →  hash("cust-A") % 3  →  partition 1  (always)
key="cust-B"  →  hash("cust-B") % 3  →  partition 0  (always)
```

So: **same key → same partition → ordered relative to each other**. This is how you keep "all events for customer A in order" without giving up parallelism.

If you don't set a key, the producer round-robins across partitions, and you get no ordering guarantees.

## How many partitions?

A topic's partition count is set at creation. You can grow it later, but not shrink. Rough starting rule for a new topic:

- Small / unsure → 3 partitions.
- High volume → start with the number of consumers you expect, plus headroom.

**Why not just go huge?** More partitions = more memory per broker, longer rebalances, more files. There's no benefit to having 1000 partitions for a topic doing 10 msg/s.

## Listing what's on the broker

In the sample project, after `docker compose up -d`:

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3 --replication-factor 1

docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic orders
```

You'll see something like:

```
Topic: orders   PartitionCount: 3   ReplicationFactor: 1
  Topic: orders   Partition: 0   Leader: 1   Replicas: 1   Isr: 1
  Topic: orders   Partition: 1   Leader: 1   Replicas: 1   Isr: 1
  Topic: orders   Partition: 2   Leader: 1   Replicas: 1   Isr: 1
```

"Leader" is the broker currently owning that partition. "Isr" = in-sync replicas (just 1 here because the sample cluster has one broker).

## Common pitfalls

- "We need ordering" → ordering exists *per partition*. Make sure the key carries the entity you want ordered (customer, account, device).
- "Let's use 100 partitions just in case" → expensive and you can't undo it cleanly.
- Producing without a key when you needed ordering → records for the same entity end up scattered across partitions.

## What's next

Now: actually producing and consuming, using the CLI tools to see records flow.

→ [03-producing-and-consuming.md](03-producing-and-consuming.md)
